package com.practice.raft.models;

import com.practice.raft.logs.LogEntry;
import com.practice.raft.messages.LogRequest;
import com.practice.raft.messages.LogResponse;
import com.practice.raft.messages.Message;
import com.practice.raft.messages.VoteRequest;
import com.practice.raft.messages.VoteResponse;
import com.practice.raft.rng.DeterministicRNG;
import com.practice.raft.simulation.Event;
import com.practice.raft.simulation.Event.ClientCommandEvent;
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

    private List<LogEntry> log = new ArrayList<>();

    private int commitIndex;

    private final RaftSimulator simulator;

    private final DeterministicRNG rng;

    private final List<Integer> peers;

    private int[] sentLength;

    private int[] ackedLength;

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
        this.sentLength = new int[this.peers.size()];
        this.ackedLength = new int[this.peers.size()];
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
        int prefixLength = this.sentLength[followerNodeId];
        long prefixTerm = prefixLength == 0 ? 0 : this.log.get(prefixLength - 1).term();

        List<LogEntry> suffix = new ArrayList<>();

        if (!this.log.isEmpty()) {
            suffix = this.log.subList(prefixLength, this.log.size());
        }

        Message logRequestMsg = new LogRequest(
            this.nodeId,
            this.currentTerm,
            prefixLength,
            prefixTerm,
            this.commitIndex,
            suffix
        );

        simulator.sendMessage(
            leaderNodeId + " Leader telling follower to replicate log. Follower " + followerNodeId,
            leaderNodeId,
            followerNodeId,
            logRequestMsg
        );
    }

    private void appendEntries(int leaderPrefixLen, int leaderCommitIndex, List<LogEntry> suffix) {
        if (suffix.size() > 0 && this.log.size() > leaderPrefixLen) {
            int index = Math.min(this.log.size(), leaderPrefixLen + suffix.size()) - 1;

            if (this.log.get(index).term() != suffix.get(index - leaderPrefixLen).term()) {
                //We need to truncate first.
                this.log.subList(leaderPrefixLen, this.log.size()).clear();
            }

            if (leaderPrefixLen + suffix.size() > this.log.size()) {
                this.log.addAll(suffix);
            }

            if (this.commitIndex < leaderCommitIndex) {
                this.commitIndex = leaderCommitIndex;
            }
        }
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
                        this.sentLength[peer] = this.log.size();
                        this.ackedLength[peer] = 0;
                        replicateLog(this.nodeId, peer);
                    }
                }

                break;
            case LogRequest logRequest:
                currentLeader = logRequest.leaderNodeId();
                this.cancelElection = true;
                logger.info(
                    "LogRequest message received at node {} from leader  {}. PrefixLength {} PrefixTerm {} CommitIndex {}",
                    this.nodeId,
                    currentLeader,
                    logRequest.prefixLength(),
                    logRequest.prefixTerm(),
                    logRequest.commitLength()
                );

                if (this.currentTerm > logRequest.currentTerm()) {
                    this.currentTerm = logRequest.currentTerm();
                    this.votedFor = null;
                    this.cancelElection = true;
                }

                if (
                    this.currentTerm == logRequest.currentTerm() &&
                    this.currentState != NodeState.FOLLOWER
                ) {
                    logger.info("Node {} changed state to FOLLOWER", this.nodeId);
                    this.currentState = NodeState.FOLLOWER;
                }

                boolean isLogOK = false;

                if (
                    this.log.size() >= logRequest.prefixLength() &&
                    (logRequest.prefixLength() == 0 ||
                        this.log.get(logRequest.prefixLength()).term() == logRequest.prefixTerm())
                ) {
                    isLogOK = true;
                }

                int ackTillLength = 0;
                boolean isLogRequestAccepted = false;
                if (this.currentTerm == logRequest.currentTerm() && isLogOK) {
                    ackTillLength = logRequest.prefixLength() + logRequest.suffix().size();
                    isLogRequestAccepted = true;
                    appendEntries(
                        logRequest.prefixLength(),
                        logRequest.commitLength(),
                        logRequest.suffix()
                    );
                }

                this.simulator.sendMessage(
                    this.nodeId +
                        " Send LogResponse message to leader " +
                        logRequest.leaderNodeId(),
                    this.nodeId,
                    logRequest.leaderNodeId(),
                    new LogResponse(
                        this.nodeId,
                        logRequest.leaderNodeId(),
                        currentTerm,
                        ackTillLength,
                        isLogRequestAccepted
                    )
                );
                break;
            case LogResponse logResponse:
                logger.info(
                    "Leader {} received logResponse message. AckedTillLength {} LogRequestAccepted {}",
                    this.nodeId,
                    logResponse.ackTillLength(),
                    logResponse.logRequestAccepted()
                );

                if (
                    this.currentTerm == logResponse.currentTerm() &&
                    this.currentState == NodeState.LEADER
                ) {
                    if (
                        logResponse.logRequestAccepted() == true &&
                        logResponse.ackTillLength() >=
                            this.ackedLength[logResponse.fromFollowerId()]
                    ) {
                        this.sentLength[logResponse.fromFollowerId()] = logResponse.ackTillLength();
                        this.ackedLength[logResponse.fromFollowerId()] =
                            logResponse.ackTillLength();
                    } else {
                        this.sentLength[logResponse.fromFollowerId()] =
                            this.sentLength[logResponse.fromFollowerId()] - 1;
                        this.replicateLog(this.nodeId, logResponse.fromFollowerId());
                    }
                } else if (this.currentTerm < logResponse.currentTerm()) {
                    this.currentTerm = logResponse.currentTerm();
                    this.currentState = NodeState.FOLLOWER;
                    this.votedFor = null;
                    this.cancelElection = true;
                }
            default:
                break;
        }
    }

    public void reactOnEvent(Event injectedEvent) {
        switch (injectedEvent) {
            case ClientCommandEvent clientCommandEvent:
                logger.info("Node {} received client command event {}", this.nodeId);
                if (this.currentState == NodeState.LEADER) {
                    this.log.add(
                        new LogEntry(this.currentTerm, clientCommandEvent.command().getBytes())
                    );
                    for (int peer : peers) {
                        //this.sentLength[peer] = this.log.size();
                        //this.ackedLength[peer] = 0;
                        replicateLog(this.nodeId, peer);
                    }
                } else {
                    logger.info(
                        "Node {} is not a leader. All commands should come to leader only.",
                        this.nodeId
                    );
                }
                break;
            default:
                break;
        }
    }
}
