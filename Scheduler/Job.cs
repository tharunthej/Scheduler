
namespace Scheduler
{
    internal readonly record struct Job(Func<Task> Work, long EnqueuedAt);

    public readonly record struct RetryPolicy(int MaxAttempts, TimeSpan BaseDelay);
}
