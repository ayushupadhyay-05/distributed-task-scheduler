package common;

/**
 * Represents the lifecycle states of a computational task.
 */
public enum TaskStatus {
    PENDING,
    ASSIGNED,
    PROCESSING,
    COMPLETED,
    FAILED,
    REASSIGNED
}
