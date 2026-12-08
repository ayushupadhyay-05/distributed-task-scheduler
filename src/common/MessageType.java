package common;

/**
 * Defines all message types exchanged over the length-prefixed JSON TCP protocol
 * between the central server, worker nodes, and clients.
 */
public enum MessageType {
    REGISTER_WORKER,
    REGISTER_CLIENT,
    REGISTER_SUCCESS,
    SUBMIT_TASK,
    TASK_SUBMITTED,
    TASK_ASSIGNED,
    TASK_PROCESSING,
    TASK_COMPLETED,
    TASK_FAILED,
    HEARTBEAT,
    HEARTBEAT_ACK,
    TASK_STATUS,
    TASK_LIST,
    RESULT,
    ERROR,
    SHUTDOWN
}
