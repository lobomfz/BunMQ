type Listener = () => void;
type JobListener = (result: unknown, error?: Error) => void;

const subscribers = new Map<string, Set<Listener>>();
const jobListeners = new Map<string, Set<JobListener>>();

export const Signal = {
  subscribe(queueName: string, listener: Listener): () => void {
    let listeners = subscribers.get(queueName);

    if (!listeners) {
      listeners = new Set();
      subscribers.set(queueName, listeners);
    }

    listeners.add(listener);

    return () => {
      listeners.delete(listener);

      if (listeners.size === 0) {
        subscribers.delete(queueName);
      }
    };
  },

  emit(queueName: string): void {
    const listeners = subscribers.get(queueName);

    if (!listeners) return;

    for (const listener of listeners) {
      listener();
    }
  },

  clear(): void {
    subscribers.clear();
    jobListeners.clear();
  },

  onJobComplete(jobId: string, callback: JobListener): () => void {
    let listeners = jobListeners.get(jobId);

    if (!listeners) {
      listeners = new Set();
      jobListeners.set(jobId, listeners);
    }

    listeners.add(callback);

    return () => {
      listeners.delete(callback);

      if (listeners.size === 0) {
        jobListeners.delete(jobId);
      }
    };
  },

  emitJobComplete(jobId: string, result: unknown, error?: Error): void {
    const listeners = jobListeners.get(jobId);

    if (!listeners) return;

    for (const callback of listeners) {
      callback(result, error);
    }

    jobListeners.delete(jobId);
  },
};
