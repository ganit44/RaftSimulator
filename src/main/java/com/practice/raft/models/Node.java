package com.practice.raft.models;

import com.practice.raft.logs.LogEntry;
import com.practice.raft.messages.LogRequest;
import com.practice.raft.messages.Message;
import com.practice.raft.messages.VoteRequest;
import com.practice.raft.messages.VoteResponse;
import com.practice.raft.rng.DeterministicRNG;
import com.practice.raft.simulation.RaftSimulator;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Node {

    private static final Logger logger = LoggerFactory.getLogger(Node.class);

    private int nodeId;

    private NodeState currentState;

    private long currentTerm = 0;

    private Integer votedFor;

    private List<Integer> votesReceived = new ArrayList<>();

    private List<LogEntry> log;

    private int commitIndex;

    private final RaftSimulator simulator;

    private final DeterministicRNG rng;

    private final List<Integer> peers;

    private boolean cancelElection = false;

    private int currentLeader = -1;

    public Node(
        int nodeId,
        List<Integer> allNodeIDs,
        RaftSimulator simulator,
        DeterministicRNG rng
    ) {
        this.nodeId = nodeId;
        this.peers = allNodeIDs
            .stream()
            .filter(n -> n != this.nodeId)
            .toList();

        this.simulator = simulator;
        this.rng = rng;
    }

    public void start() {
        long electionTimer = 500L + this.rng.nextLong();
        simulator.scheduleAfter(this.nodeId + "Try to become candidate", electionTimer, () -> {
            this.becomeCandidate();
        });
    }

    private void becomeCandidate() {
        if (this.cancelElection == true) {
            logger.info(
                "Cancelling the candidature of nodeid {} as leader has been elected.",
                this.nodeId
            );
            this.cancelElection = false;
            return;
        }
        logger.info(
            "{} trying to become candidate. TimeNow {}",
            this.nodeId,
            simulator.nowMillis()
        );
        this.currentTerm = this.currentTerm + 1;
        this.currentState = NodeState.CANDIDATE;
        this.votedFor = this.nodeId;
        this.votesReceived = new ArrayList<>(List.of(this.nodeId));

        long lastTerm = 0;
        int logSize = 0;
        if (log != null && !log.isEmpty()) {
            logSize = this.log.size() - 1;
            lastTerm = this.log.get(logSize).term();
        }

        for (int peer : peers) {
            simulator.sendMessage(
                this.nodeId + " Trying to become leader. Sending message to peer " + peer,
                nodeId,
                peer,
                new VoteRequest(nodeId, currentTerm, logSize, lastTerm)
            );
        }
    }

    public void replicateLog(int leaderNodeId, int followerNodeId) {
        simulator.sendMessage(
            leaderNodeId + " Leader telling follower to replicate log. Follower " + followerNodeId,
            leaderNodeId,
            followerNodeId,
            new LogRequest(this.nodeId, this.currentTerm, 0, 0, 0, new ArrayList<>())
        );
    }

    public void reactOnMessage(int fromNodeId, Message msg) {
        switch (msg) {
            case VoteRequest vRequest:
                if (this.currentTerm < vRequest.currentTerm()) {
                    this.currentTerm = vRequest.currentTerm();
                    this.currentState = NodeState.FOLLOWER;
                    this.votedFor = null;
                }

                long lastTerm = 0;
                int logSize = 0;

                if (log != null && !log.isEmpty()) {
                    logSize = log.size() - 1;
                    lastTerm = log.get(logSize).term();
                }

                boolean logOK = false;

                if (
                    lastTerm < vRequest.lastTerm() ||
                    (lastTerm == vRequest.lastTerm() && logSize <= vRequest.logLenth())
                ) logOK = true;

                if (logOK) {
                    this.votedFor = fromNodeId;
                    simulator.sendMessage(
                        this.nodeId + "Voted for leader" + fromNodeId,
                        this.nodeId,
                        fromNodeId,
                        new VoteResponse(this.nodeId, fromNodeId, this.currentTerm, true)
                    );
                } else {
                    simulator.sendMessage(
                        "NOT Voted for leader",
                        this.nodeId,
                        fromNodeId,
                        new VoteResponse(this.nodeId, fromNodeId, this.currentTerm, false)
                    );
                }

                break;
            case VoteResponse vResponse:
                logger.info(
                    "NodeId {} . Received vote response from {}",
                    this.nodeId,
                    vResponse.fromNodeId()
                );
                if (
                    this.currentState == NodeState.CANDIDATE &&
                    this.currentTerm == vResponse.currentTerm() &&
                    vResponse.leaderAccepted() == true
                ) {
                    this.votesReceived.add(vResponse.fromNodeId());

                    if (this.votesReceived.containsAll(this.peers)) {
                        this.currentState = NodeState.LEADER;
                        logger.info("NODE {} DECLARING ITSELF AS LEADER", this.nodeId);
                    }
                }

                if (this.currentTerm < vResponse.currentTerm()) {
                    this.currentState = NodeState.FOLLOWER;
                    this.votedFor = null;
                }

                if (this.currentState == NodeState.LEADER) {
                    for (int peer : peers) {
                        replicateLog(this.nodeId, peer);
                    }
                }
                break;
            case LogRequest logRequest:
                currentLeader = logRequest.leaderNodeId();
                this.cancelElection = true;
                logger.info("Follower {} saying my leader is {}", this.nodeId, currentLeader);
            default:
                break;
        }
    }
}
