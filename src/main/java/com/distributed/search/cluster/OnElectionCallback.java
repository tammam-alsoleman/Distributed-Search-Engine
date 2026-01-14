package com.distributed.search.cluster;

/**
 * Interface used to define actions to be triggered after the leader election process.
 */
public interface OnElectionCallback {

    // Triggered when this node becomes the Leader (Coordinator)
    void onElectedToBeLeader();

    // Triggered when this node is a Worker
    void onWorker();
}