using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;

namespace Scheduler
{
    public class JobQueue
    {
        #region Fields

        private readonly Queue<Job>[] _jobQueues;

        private readonly Lock _lock = new();

        private readonly SemaphoreSlim _semaphore;

        private readonly int _numberOfTasks;

        private Task[]? _tasks;

        private CancellationTokenSource? _cts;

        private readonly TimeSpan? _agingInterval;

        #endregion

        #region Constructor

        // workerCount: max number of jobs running at the same time
        public JobQueue(int workerCount = 1, TimeSpan? agingInterval = null)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(workerCount, nameof(workerCount));
            if (agingInterval is { } interval)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero, nameof(agingInterval));
            }

            int size = Enum.GetNames<Priority>().Length;

            _jobQueues = new Queue<Job>[size];

            foreach (Priority p in Enum.GetValues<Priority>())
            {
                _jobQueues[(int) p] = new Queue<Job>();
            }

            _semaphore = new SemaphoreSlim(0);
            _numberOfTasks = workerCount;
            _agingInterval = agingInterval;
        }

        #endregion

        /// <summary>
        /// Adds a job to the queue for processing. (only for synchronous jobs)
        /// </summary>
        /// <param name="action">Job that needs to be run. Normal sync jobs run on pool threads and should be short, and LongRunning is for jobs that block or run for a long time</param>
        /// <param name="priority">Priority of the job</param>
        /// <param name="option">Options for the job</param>
        /// <param name="cancellationToken">The token to monitor for cancellation requests</param>
        /// <returns>The task representing an asynchronous operation, used for signaling completion</returns>
        public Task Submit(Action action, Priority priority = Priority.Moderate, JobOption option = JobOption.None, CancellationToken cancellationToken = default, RetryPolicy? retry = null)
        {
            ArgumentNullException.ThrowIfNull(action);
            Func<Task> wrappedAction = option switch
            {
                JobOption.None => () =>
                                    {
                                        action();
                                        return Task.CompletedTask;
                                    }
                ,
                JobOption.LongRunning => () =>
                                    {
                                        Task task = Task.Factory.StartNew(action, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
                                        return task;
                                    }

                ,
                _ => throw new ArgumentOutOfRangeException(nameof(option), option, "Invalid job option value provided."),
            };
            return Submit(wrappedAction, priority, cancellationToken, retry);
        }

        /// <summary>
        /// Adds a job to queue for processing. (For async jobs)
        /// </summary>
        /// <param name="work">Work that needs to be run asynchronously</param>
        /// <param name="priority">Priority of the work</param>
        /// <param name="cancellationToken">The token to monitor for cancellation requests</param>
        /// <exception cref="ArgumentOutOfRangeException"></exception>
        /// <returns>The task representing an asynchronous operation, used for signaling completion</returns>
        public Task Submit(Func<Task> work, Priority priority = Priority.Moderate, CancellationToken cancellationToken = default, RetryPolicy? retry = null)
        {
            ArgumentNullException.ThrowIfNull(work);

            Func<CancellationToken, Task> workWrapper = (_ => work());
            return Submit(workWrapper, priority, cancellationToken, retry: retry);
        }

        /// <summary>
        /// Adds a job with cancellation token to queue for processing (async jobs)
        /// </summary>
        /// <param name="work">Work that needs to be run asynchronously</param>
        /// <param name="priority">Priority of the work</param>
        /// <param name="cancellationToken">The token to monitor for cancellation requests</param>
        /// <param name="timeout">The timeout for the job. Starts when the job is started</param>
        /// <param name="retry">The retry policy for the job. If null, no retry will be attempted</param>
        /// <returns>The task representing an asynchronous operation, used for signaling completion</returns>
        /// <exception cref="ArgumentOutOfRangeException"></exception>
        public Task Submit(Func<CancellationToken, Task> work, Priority priority = Priority.Moderate, CancellationToken cancellationToken = default, TimeSpan? timeout = null, RetryPolicy? retry = null)
        {
            ArgumentNullException.ThrowIfNull(work);

            if (!Enum.IsDefined(priority))
            {
                throw new ArgumentOutOfRangeException(nameof(priority), priority, "Invalid order priority value provided.");
            }

            if (timeout is { } t && t <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(timeout), timeout, "Timeout must be greater than zero.");
            }

            if (retry is { } policy)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(policy.MaxAttempts, 1, nameof(retry));
                ArgumentOutOfRangeException.ThrowIfLessThan(policy.BaseDelay, TimeSpan.Zero, nameof(retry));
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return Task.FromCanceled(cancellationToken);
            }

            TaskCompletionSource tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            const int Queued = 0, Started = 1, Canceled = 2;
            int state = Queued;
            CancellationTokenRegistration registration = default;

            Func<Task> wrappedWork = async () =>
            {
                int previous = Interlocked.CompareExchange(ref state, Started, Queued);
                if (previous != Queued)
                {
                    registration.Dispose();
                    return;
                }

                CancellationTokenSource? timeoutSource = null;
                CancellationToken jobToken = cancellationToken;
                if (timeout is { } limit)
                {
                    timeoutSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    timeoutSource.CancelAfter(limit);
                    jobToken = timeoutSource.Token;
                }

                try
                {
                    int attempt = 0;

                    while(true)
                    {
                        attempt++;
                        try
                        {
                            Task? task = work(jobToken);
                            if (task is not null)
                            {
                                await task;
                            }
                            break; // Success, exit the retry loop
                        }
                        catch (Exception ex) when (retry is not null && attempt < retry.Value.MaxAttempts)
                        {
                            TimeSpan delay = TimeSpan.FromTicks(retry.Value.BaseDelay.Ticks * (1L << (attempt - 1))); // Exponential backoff
                            Console.WriteLine($"Attempt {attempt} failed: {ex.Message}. Retrying in {delay}...");
                            await Task.Delay(delay, jobToken);
                        }
                    }
                    
                    tcs.SetResult();
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    tcs.SetCanceled(cancellationToken);
                }
                catch (OperationCanceledException) when (timeoutSource?.IsCancellationRequested == true)
                {
                    tcs.SetException(new TimeoutException($"The job has timed out after {timeout}."));
                }
                catch (Exception ex) 
                {
                    Console.WriteLine($"Exception occurred while processing job: {ex}");
                    tcs.SetException(ex);
                }
                finally
                {
                    registration.Dispose();
                    timeoutSource?.Dispose();
                }
            };

            registration = cancellationToken.Register(() =>
            {
                if (Interlocked.CompareExchange(ref state, Canceled, Queued) == Queued)
                {
                    tcs.SetCanceled(cancellationToken);
                }
            });

            lock (_lock)
            {
                var timestamp = Stopwatch.GetTimestamp();
                Job job = new Job(wrappedWork, timestamp);
                _jobQueues[(int)priority].Enqueue(job);
            }

            _semaphore.Release();
            return tcs.Task;  // The returned task is used for signaling completion of the job, but can be used for tracking if needed.
        }

        /// <summary>
        /// Begins processing the jobs in the queue in a loop.
        /// </summary>
        public void StartProcess()
        {
            if (_tasks is null)
            {
                _cts = new CancellationTokenSource();

                CancellationToken cancellationToken = _cts.Token;

                _tasks = new Task[_numberOfTasks];

                for (int i=0; i<_numberOfTasks; i++)
                {
                    _tasks[i] = Task.Run(() => ProcessJobsAsync(cancellationToken));
                }
            }
            else
            {
                throw new InvalidOperationException("The process is already running");
            }
        }

        /// <summary>
        /// Stops the currently running process, if any.
        /// Queued jobs - will remain in the queue and can be processed later.
        /// Running jobs - will be finished before the process stops.
        /// Blocks until the worker threads have returned.
        /// </summary>
        public void StopProcess()
        {
            StopProcessAsync().GetAwaiter().GetResult();
        }

        public async Task StopProcessAsync()
        {
            if (_tasks is not null)
            {
                try
                {
                    _cts!.Cancel();

                    await Task.WhenAll(_tasks);
                }
                finally
                {
                    _cts?.Dispose();
                    _tasks = null;
                }
            }
        }

        #region Private Methods

        private async Task ProcessJobsAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (true)
                {
                    await _semaphore.WaitAsync(cancellationToken);
                    
                    if (!TryTakeNextJob(out Func<Task>? work))
                    {
                        Debug.Fail("A worker held a ticket but no job found. This should never happen.");
                        continue;
                    }

                    try
                    {
                        Task? task = work();

                        if (task is not null)
                        {
                            await task;
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"Exception occurred while processing job: {ex}");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Operation is cancelled
            }
        }

        /// <summary>
        /// Lower number = higher priority. A job is promoted one level for every full
        /// aging interval it has waited, but never above High (index 0).
        /// </summary>
        internal static int GetEffectivePriority(int queueIndex, long enqueuedAt, long now, TimeSpan? agingInterval)
        {
            if (agingInterval is not { } interval)
            {
                return queueIndex;                                   // strict priority: no aging
            }

            TimeSpan waited = Stopwatch.GetElapsedTime(enqueuedAt, now);
            long levelsPromoted = waited.Ticks / interval.Ticks;     // whole intervals waited; long, so no overflow

            return (int)Math.Clamp(queueIndex - levelsPromoted, 0, queueIndex);
        }

        /// <summary>
        /// Picks the next job (best effective priority; oldest wins a tie) and removes it
        /// from its queue. Returns false if every queue is empty.
        /// </summary>
        private bool TryTakeNextJob([NotNullWhen(true)] out Func<Task>? work)
        {
            lock (_lock)
            {
                long now = Stopwatch.GetTimestamp();     // one reading for the whole scan, inside the lock

                int bestQueue = -1;
                int bestEffectivePriority = int.MaxValue;
                long bestEnqueuedAt = long.MaxValue;

                for (int i = 0; i < _jobQueues.Length; i++)
                {
                    if (!_jobQueues[i].TryPeek(out Job head))
                    {
                        continue;                        // this queue is empty
                    }

                    int effective = GetEffectivePriority(i, head.EnqueuedAt, now, _agingInterval);

                    bool isBetter = effective < bestEffectivePriority
                         || (effective == bestEffectivePriority && head.EnqueuedAt < bestEnqueuedAt);   // tie: oldest first

                    if (isBetter)
                    {
                        bestQueue = i;
                        bestEffectivePriority = effective;
                        bestEnqueuedAt = head.EnqueuedAt;
                    }
                }

                if (bestQueue < 0)
                {
                    work = null;
                    return false;
                }

                work = _jobQueues[bestQueue].Dequeue().Work;
                return true;
            }
        }

        #endregion
    }
}
