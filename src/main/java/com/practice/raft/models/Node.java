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
        //Its purpose is to send any new log entries from
        //the leader to the follower node with ID followerId. It first sets the variable suffix to the suffix of the log
        //starting with index sentLength[followerId], if it exists. That is, if sentLength[followerId] is the number of
        //log entries already sent to followerId, then suffix contains the remaining entries that have not yet been
        //sent. If sentLength[followerId] = log.length, the variable suffix is set to the empty array.
        //ReplicateLog then sends a LogRequest message to followerId containing suffix as well as several
        //other values: the ID of the leader; its current term; the length of the log prefix that precedes suffix; the
        //term of the last log entry preceding suffix; and commitLength, which is the number of log entries that
        //have been committed, as counted from the start of the log.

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
        //AppendEntries function, which a follower calls to extend its log with entries
        //received from the leader. prefixLen is the number of log entries that precede the new suffix.
        //If the follower’s log already contains entries at log[prefixLen] and beyond, we need to check whether they match
        //the log entries in suffix. We pick the last log index we can compare between leader and follower (either
        //the last entry in the follower’s log or the last entry in suffix, whichever comes first) and compare the terms
        //at that log index.

        //If they are inconsistent we have to truncate the log, keeping only the first prefixLen
        //entries and discarding the rest. Such inconsistency could happen if the existing log entries came from a
        //previous leader, which has now been superseded by a new leader.

        //Next, any new entries that are not already present in the follower’s log are appended to the log. This
        //operation is idempotent in case the LogRequest message is duplicated.

        //Finally, the follower checks whether the integer leaderCommit in the LogRequest message is greater
        //than its local variable commitLength. If so, this means that new records are ready to be committed and
        //delivered to the application. The follower moves its commitLength forward and performs the total order
        //broadcast delivery of the messages in the appropriate log entries.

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
                //vRequest is received from candidate. Current processing node may be any node (can be old term leader also.)
                //If current's node term is less than candidate's term, then clear votedFor variable.
                //If the candidate’s term is greater than the recipient’s current term, the recipient becomes a follower in that
                //term (even if it was a leader in a previous term).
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

                //It then checks whether the candidate’s log is at least as up-to-date as its own log;
                // this prevents a candidate with an outdated log from becoming leader, which
                //could lead to the loss of committed log entries. The candidate’s log is acceptable if the term of its last
                //log entry is higher than the term of the last log entry on the node that received the VoteRequest message.

                //Moreover, the log is also acceptable if the terms are the same and the candidate’s log contains at least
                //as many entries as the recipient’s log.
                //

                //term@index
                //Exact tie (equal length, same last term): Candidate has [1@1, 2@2] and voter has [1@1, 2@2]. Both last terms are 2, 2 >= 2 holds → acceptable.
                //Candidate strictly ahead in length (same last term): Candidate has [1@1, 2@2, 2@3] and voter has [1@1, 2@2]. Both last terms are 2, 3 >= 2 holds → acceptable.
                //Candidate behind in length (same last term) — rejected: Candidate has [1@1, 2@2] and voter has [1@1, 2@2, 2@3]. Both last terms are 2, 2 >= 3 is false → vote denied.
                if (
                    lastTerm < vRequest.lastTerm() ||
                    (lastTerm == vRequest.lastTerm() && logSize <= vRequest.logLenth())
                ) logOK = true;

                if (
                    this.currentTerm == vRequest.currentTerm() &&
                    logOK &&
                    (this.votedFor == null || this.votedFor == fromNodeId)
                ) {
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

                    /*For now, we are treating as leader if candidate has got all the votes. */
                    if (this.votesReceived.containsAll(this.peers)) {
                        this.currentLeader = this.nodeId;
                        this.currentState = NodeState.LEADER;
                        logger.info("NODE {} DECLARING ITSELF AS LEADER", this.nodeId);
                    }
                }

                //If the term in the response is higher than the candidate’s term, the candidate cancels the election and transitions back
                //into the follower state.
                if (this.currentTerm < vResponse.currentTerm()) {
                    this.currentState = NodeState.FOLLOWER;
                    this.votedFor = null;
                }

                //As its first action as a leader, it updates the sentLength and ackedLength variables (explained below), and then calls
                //the ReplicateLog function (defined on Slide 116) for each follower. This has the effect of sending a
                //message to each follower, informing them about the new leader.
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

                //When a follower receives a LogRequest message from the leader it processes the message.
                // First, if the message is for a later term than the follower has previously seen, it updates its
                //current term and accepts the sender of the message as leader. The recipient of the message may also be
                //a candidate in the same term; if so, it also becomes a follower and recognises the sender as leader.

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

                //Next, the follower checks if its log is consistent with that of the leader. prefixLen is the number of
                //log entries that precede the new suffix contained in the LogRequest message. The follower requires that
                //its log is at least as long as prefixLen (i.e. it is not missing any entries), and that the term of the last log
                //entry in the prefixLen prefix of the follower’s log is the same as the term of the same log entry on the
                //leader. Raft ensures that if two nodes have the same term number at the same index of the log, then
                //their logs are identical up to and including that index. Therefore, if the logOk variable is set to true, that
                //means the follower’s first prefixLen log entries are identical to the corresponding log prefix on the leader.
                if (
                    this.log.size() >= logRequest.prefixLength() &&
                    (logRequest.prefixLength() == 0 ||
                        this.log.get(logRequest.prefixLength()).term() == logRequest.prefixTerm())
                ) {
                    isLogOK = true;
                }

                //If the LogRequest message is for the expected term and if logOk, then the follower accepts the message
                // and calls the AppendEntries function to add suffix to its own log.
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

                //It then replies to the leader with a LogResponse message containing the follower’s ID, the current term, an
                //acknowledgement of the number of log entries received, and the value true indicating that the LogRequest
                //was successful. If the message is from an outdated term or logOk is false, the follower replies with a
                //LogResponse containing false to indicate an error.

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

                //A leader receiving a LogResponse message first checks the term in the message: if the sender’s term
                //is later than the recipient’s term, that means a new leader election has been started, and so this node
                //transitions from leader to follower. Messages with an outdated term are ignored. For messages with the
                //correct term, we check the success boolean field to see whether the follower accepted the log entries.
                if (
                    this.currentTerm == logResponse.currentTerm() &&
                    this.currentState == NodeState.LEADER
                ) {
                    //If success = true, the leader updates sentLength and ackedLength to reflect the number of log entries
                    //acknowledged by the follower, and then calls the CommitLogEntries function
                    if (
                        logResponse.logRequestAccepted() == true &&
                        logResponse.ackTillLength() >=
                            this.ackedLength[logResponse.fromFollowerId()]
                    ) {
                        this.sentLength[logResponse.fromFollowerId()] = logResponse.ackTillLength();
                        this.ackedLength[logResponse.fromFollowerId()] =
                            logResponse.ackTillLength();
                    } else {
                        //If success = false, we know that the follower did not accept the log entries because its logOk variable was false. In
                        //this case, the leader decrements the sentLength value for this follower, and calls ReplicateLog to retry
                        //sending the LogRequest message starting with an earlier log entry. This may happen multiple times, but
                        //eventually the leader will send the follower an array of entries that cleanly extends the follower’s existing
                        //log, at which point the follower will accept the LogRequest.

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
                //A new entry is added to the log when the application wishes to broadcast a
                //message through total order broadcast. A leader can simply go ahead and append a new entry to its log,
                //while any other node needs to ask the leader to do this on its behalf, via a FIFO link (to ensure FIFO-
                //total order broadcast). The leader then updates its own entry in ackedLength to log.length, indicating
                //that it has acknowledged its own addition to the log, and calls ReplicateLog for each other node.

                logger.info("Node {} received client command event {}", this.nodeId);
                if (this.currentState == NodeState.LEADER) {
                    this.log.add(
                        new LogEntry(this.currentTerm, clientCommandEvent.command().getBytes())
                    );
                    peers.forEach(peer -> replicateLog(this.nodeId, peer));
                } else {
                    //Currently FIFO channel to forward messages to leader is not implemented.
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
