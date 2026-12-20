---------------------------- MODULE AMQPAdapter ----------------------------
(***************************************************************************
 * Formal model of github.com/ivan-makarenkov/go-amqp-adapter.
 *
 * Matches the implementation in:
 *   client.go, queue.go, consumer_loop.go, delivery.go, retryable.go
 *
 * Modeling notes:
 *   - Publisher and consumer are separate AMQP clients.
 *   - One consumer worker; QoS=1.
 *   - Retry topology: Reject/DLX delay queue; panic in retry mode is
 *     FailHandler+Ack because Nack(requeue=false) would dead-letter.
 *   - Shutdown closes publishers and cancels consumers, waits for inflight
 *     acks, then closes consumer channels.
 *   - Unexpected consumer channel loss requeues an unacked delivery.
 *   - Publisher confirms are matched by delivery tag, so a leftover confirm
 *     cannot acknowledge a later Publish.
 *
 * Check:
 *   tlc -config AMQPAdapter.cfg AMQPAdapter
 ***************************************************************************)

EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
  MaxMsgId,
  RetryMode,
  MaxConsumers

ASSUME MaxMsgId \in Nat /\ MaxMsgId >= 1
ASSUME RetryMode \in BOOLEAN
ASSUME MaxConsumers \in Nat /\ MaxConsumers >= 1

MessageIds == 1..MaxMsgId
NoMsg == 0
MsgOrNone == MessageIds \cup {NoMsg}

ClientStates == {"Disconnected", "Connected", "Ready", "Closed"}

MsgLocations == {
  "Unpublished",
  "MainQueue",
  "Unacked",
  "DelayQueue",
  "Failed",
  "Done",
  "Dropped"
}

VARIABLES
  pubState,
  consState,
  pubStarted,
  registered,
  startedWorkers,
  consumersStarted,
  shuttingDown,
  shutdownPhase,       \* "run" | "draining" | "done"
  inflight,
  unacked,
  handlerRunning,
  brokerRequeued,
  publishInFlight,
  staleConfirm,        \* leftover confirm after canceled wait
  lastPublishAcked,
  lastPublishId,
  msgLoc,
  msgExpired,
  nextMsgId,
  failHandled,
  panicSeen,
  consuming            \* consumer not canceled

vars == <<
  pubState, consState, pubStarted, registered, startedWorkers,
  consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
  handlerRunning, brokerRequeued, publishInFlight, staleConfirm,
  lastPublishAcked, lastPublishId, msgLoc, msgExpired,
  nextMsgId, failHandled, panicSeen, consuming
>>

----------------------------------------------------------------------------
TypeOK ==
  /\ pubState \in ClientStates
  /\ consState \in ClientStates
  /\ pubStarted \in BOOLEAN
  /\ registered \in 0..MaxConsumers
  /\ startedWorkers \in 0..MaxConsumers
  /\ consumersStarted \in BOOLEAN
  /\ shuttingDown \in BOOLEAN
  /\ shutdownPhase \in {"run", "draining", "done"}
  /\ inflight \in 0..1
  /\ unacked \in MsgOrNone
  /\ handlerRunning \in BOOLEAN
  /\ brokerRequeued \in BOOLEAN
  /\ publishInFlight \in BOOLEAN
  /\ staleConfirm \in BOOLEAN
  /\ lastPublishAcked \in BOOLEAN
  /\ lastPublishId \in MsgOrNone
  /\ msgLoc \in [MessageIds -> MsgLocations]
  /\ msgExpired \in [MessageIds -> BOOLEAN]
  /\ nextMsgId \in 1..(MaxMsgId + 1)
  /\ failHandled \in [MessageIds -> BOOLEAN]
  /\ panicSeen \in [MessageIds -> BOOLEAN]
  /\ consuming \in BOOLEAN

Init ==
  /\ pubState = "Disconnected"
  /\ consState = "Disconnected"
  /\ pubStarted = FALSE
  /\ registered = 0
  /\ startedWorkers = 0
  /\ consumersStarted = FALSE
  /\ shuttingDown = FALSE
  /\ shutdownPhase = "run"
  /\ inflight = 0
  /\ unacked = NoMsg
  /\ handlerRunning = FALSE
  /\ brokerRequeued = FALSE
  /\ publishInFlight = FALSE
  /\ staleConfirm = FALSE
  /\ lastPublishAcked = FALSE
  /\ lastPublishId = NoMsg
  /\ msgLoc = [m \in MessageIds |-> "Unpublished"]
  /\ msgExpired = [m \in MessageIds |-> FALSE]
  /\ nextMsgId = 1
  /\ failHandled = [m \in MessageIds |-> FALSE]
  /\ panicSeen = [m \in MessageIds |-> FALSE]
  /\ consuming = FALSE

MainQueueIds == { m \in MessageIds : msgLoc[m] = "MainQueue" }
DelayQueueIds == { m \in MessageIds : msgLoc[m] = "DelayQueue" }

Live == shutdownPhase = "run"
Draining == shutdownPhase = "draining"

----------------------------------------------------------------------------
AddConsumer ==
  /\ Live
  /\ ~consumersStarted
  /\ registered < MaxConsumers
  /\ registered' = registered + 1
  /\ UNCHANGED <<
       pubState, consState, pubStarted, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

\* InitConsumer takes the store lock, snapshots, and marks started atomically.
InitConsumer ==
  /\ Live
  /\ ~consumersStarted
  /\ registered > 0
  /\ consumersStarted' = TRUE
  /\ startedWorkers' = registered
  /\ consState' = IF consState = "Disconnected" THEN "Connected" ELSE consState
  /\ UNCHANGED <<
       pubState, pubStarted, registered, shuttingDown, shutdownPhase,
       inflight, unacked, handlerRunning, brokerRequeued, publishInFlight,
       staleConfirm, lastPublishAcked, lastPublishId,
       msgLoc, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

InitConsumerEmpty ==
  /\ Live
  /\ ~consumersStarted
  /\ registered = 0
  /\ UNCHANGED vars

AddConsumerAfterStartRejected ==
  /\ Live
  /\ consumersStarted
  /\ UNCHANGED vars

----------------------------------------------------------------------------
PubDialSuccess ==
  /\ Live
  /\ pubStarted
  /\ pubState = "Disconnected"
  /\ pubState' = "Connected"
  /\ UNCHANGED <<
       consState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

PubInitSuccess ==
  /\ Live
  /\ pubState = "Connected"
  /\ pubState' = "Ready"
  /\ staleConfirm' = FALSE
  /\ UNCHANGED <<
       consState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, lastPublishAcked,
       lastPublishId, msgLoc, msgExpired, nextMsgId, failHandled, panicSeen,
       consuming
     >>

PubConnLost ==
  /\ Live
  /\ pubState \in {"Connected", "Ready"}
  /\ ~publishInFlight
  /\ pubState' = "Disconnected"
  /\ staleConfirm' = FALSE
  /\ UNCHANGED <<
       consState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, lastPublishAcked,
       lastPublishId, msgLoc, msgExpired, nextMsgId, failHandled, panicSeen,
       consuming
     >>

ConsInitSuccess ==
  /\ Live
  /\ consumersStarted
  /\ consState = "Connected"
  /\ consState' = "Ready"
  /\ consuming' = TRUE
  /\ UNCHANGED <<
       pubState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen
     >>

ConsChannelLost ==
  /\ Live
  /\ consState = "Ready"
  /\ consState' = "Connected"
  /\ consuming' = FALSE
  /\ IF unacked # NoMsg /\ ~brokerRequeued
        THEN /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "MainQueue"]
             /\ brokerRequeued' = TRUE
        ELSE /\ UNCHANGED <<msgLoc, brokerRequeued>>
  /\ UNCHANGED <<
       pubState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, failHandled, panicSeen
     >>

ConsReconnect ==
  /\ Live
  /\ consumersStarted
  /\ consState = "Disconnected"
  /\ consState' = "Connected"
  /\ UNCHANGED <<
       pubState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

ConsConnLost ==
  /\ Live
  /\ consState \in {"Connected", "Ready"}
  /\ consState' = "Disconnected"
  /\ consuming' = FALSE
  /\ IF unacked # NoMsg /\ ~brokerRequeued
        THEN /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "MainQueue"]
             /\ brokerRequeued' = TRUE
        ELSE /\ UNCHANGED <<msgLoc, brokerRequeued>>
  /\ UNCHANGED <<
       pubState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, failHandled, panicSeen
     >>

----------------------------------------------------------------------------
PublishEnsureConnected ==
  /\ Live
  /\ ~pubStarted
  /\ pubStarted' = TRUE
  /\ UNCHANGED <<
       pubState, consState, registered, startedWorkers, consumersStarted,
       shuttingDown, shutdownPhase, inflight, unacked, handlerRunning,
       brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

PublishStart ==
  /\ Live
  /\ pubStarted
  /\ pubState = "Ready"
  /\ ~publishInFlight
  /\ nextMsgId <= MaxMsgId
  /\ publishInFlight' = TRUE
  /\ lastPublishAcked' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, staleConfirm,
       lastPublishId, msgLoc, msgExpired, nextMsgId, failHandled, panicSeen,
       consuming
     >>

\* waitPublishConfirm skips DeliveryTag < expected, so a leftover confirm
\* cannot complete a later publish.
SkipStaleConfirm ==
  /\ staleConfirm
  /\ staleConfirm' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, publishInFlight,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

PublishConfirmAck ==
  /\ Live
  /\ publishInFlight
  /\ ~staleConfirm
  /\ LET m == nextMsgId IN
       /\ msgLoc' = [msgLoc EXCEPT ![m] = "MainQueue"]
       /\ nextMsgId' = nextMsgId + 1
       /\ lastPublishId' = m
  /\ publishInFlight' = FALSE
  /\ lastPublishAcked' = TRUE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, staleConfirm, msgExpired,
       failHandled, panicSeen, consuming
     >>

PublishCancelLeavesConfirm ==
  /\ Live
  /\ publishInFlight
  /\ publishInFlight' = FALSE
  /\ staleConfirm' = TRUE
  /\ lastPublishAcked' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, lastPublishId, msgLoc, msgExpired,
       nextMsgId, failHandled, panicSeen, consuming
     >>

PublishConfirmNack ==
  /\ Live
  /\ publishInFlight
  /\ publishInFlight' = FALSE
  /\ lastPublishAcked' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, staleConfirm, lastPublishId, msgLoc,
       msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

----------------------------------------------------------------------------
Deliver ==
  /\ Live
  /\ consumersStarted
  /\ consuming
  /\ consState = "Ready"
  /\ unacked = NoMsg
  /\ ~handlerRunning
  /\ MainQueueIds # {}
  /\ LET m == CHOOSE x \in MainQueueIds : TRUE IN
       /\ unacked' = m
       /\ msgLoc' = [msgLoc EXCEPT ![m] = "Unacked"]
       /\ inflight' = 1
       /\ handlerRunning' = TRUE
       /\ brokerRequeued' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, publishInFlight,
       staleConfirm, lastPublishAcked, lastPublishId,
       msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

AckSucceeds ==
  /\ ~brokerRequeued
  /\ consState = "Ready"
  /\ shutdownPhase \in {"run", "draining"}

HandleSuccess ==
  /\ handlerRunning
  /\ unacked # NoMsg
  /\ AckSucceeds
  /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "Done"]
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

HandleErrorNoRetry ==
  /\ handlerRunning
  /\ unacked # NoMsg
  /\ ~RetryMode
  /\ AckSucceeds
  /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "MainQueue"]
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

HandleRetryable ==
  /\ handlerRunning
  /\ unacked # NoMsg
  /\ RetryMode
  /\ ~msgExpired[unacked]
  /\ AckSucceeds
  /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "DelayQueue"]
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

HandlePermanentFail ==
  /\ handlerRunning
  /\ unacked # NoMsg
  /\ RetryMode
  /\ AckSucceeds
  /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "Failed"]
  /\ failHandled' = [failHandled EXCEPT ![unacked] = TRUE]
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, panicSeen, consuming
     >>

HandlePanic ==
  /\ handlerRunning
  /\ unacked # NoMsg
  /\ AckSucceeds
  /\ panicSeen' = [panicSeen EXCEPT ![unacked] = TRUE]
  /\ IF RetryMode
        THEN /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "Failed"]
             /\ failHandled' = [failHandled EXCEPT ![unacked] = TRUE]
        ELSE /\ msgLoc' = [msgLoc EXCEPT ![unacked] = "Dropped"]
             /\ UNCHANGED failHandled
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgExpired, nextMsgId, consuming
     >>

HandleAfterRequeueSuccess ==
  /\ handlerRunning
  /\ brokerRequeued
  /\ unacked # NoMsg
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ brokerRequeued' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, publishInFlight,
       staleConfirm, lastPublishAcked, lastPublishId,
       msgLoc, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

HandleAfterRequeueFail ==
  /\ handlerRunning
  /\ brokerRequeued
  /\ unacked # NoMsg
  /\ RetryMode
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ brokerRequeued' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, publishInFlight,
       staleConfirm, lastPublishAcked, lastPublishId,
       msgLoc, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

HandleAfterRequeueNoRetry ==
  /\ handlerRunning
  /\ brokerRequeued
  /\ unacked # NoMsg
  /\ ~RetryMode
  /\ unacked' = NoMsg
  /\ inflight' = 0
  /\ handlerRunning' = FALSE
  /\ brokerRequeued' = FALSE
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, publishInFlight,
       staleConfirm, lastPublishAcked, lastPublishId,
       msgLoc, msgExpired, nextMsgId, failHandled, panicSeen, consuming
     >>

DelayExpire ==
  /\ shutdownPhase # "done"
  /\ RetryMode
  /\ DelayQueueIds # {}
  /\ LET m == CHOOSE x \in DelayQueueIds : TRUE IN
       msgLoc' = [msgLoc EXCEPT ![m] = "MainQueue"]
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgExpired, nextMsgId,
       failHandled, panicSeen, consuming
     >>

MarkExpired ==
  /\ RetryMode
  /\ \E m \in MessageIds :
       /\ msgLoc[m] \in {"MainQueue", "Unacked", "DelayQueue"}
       /\ ~msgExpired[m]
       /\ msgExpired' = [msgExpired EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<
       pubState, consState, pubStarted, registered, startedWorkers,
       consumersStarted, shuttingDown, shutdownPhase, inflight, unacked,
       handlerRunning, brokerRequeued, publishInFlight, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, nextMsgId,
       failHandled, panicSeen, consuming
     >>

----------------------------------------------------------------------------
\* Shutdown: close publishers, cancel consumers, wait inflight, then close
\* consumer channels. In-flight handlers can still ack.

ShutdownStartDrain ==
  /\ shutdownPhase = "run"
  /\ shuttingDown' = TRUE
  /\ shutdownPhase' = "draining"
  /\ pubState' = "Closed"
  /\ consuming' = FALSE
  /\ publishInFlight' = FALSE
  /\ UNCHANGED <<
       consState, pubStarted, registered, startedWorkers, consumersStarted,
       inflight, unacked, handlerRunning, brokerRequeued, staleConfirm,
       lastPublishAcked, lastPublishId, msgLoc, msgExpired,
       nextMsgId, failHandled, panicSeen
     >>

ShutdownCloseConsumers ==
  /\ Draining
  /\ ~handlerRunning
  /\ inflight = 0
  /\ consState' = "Closed"
  /\ shutdownPhase' = "done"
  /\ UNCHANGED <<
       pubState, pubStarted, registered, startedWorkers, consumersStarted,
       shuttingDown, inflight, unacked, handlerRunning, brokerRequeued,
       publishInFlight, staleConfirm, lastPublishAcked,
       lastPublishId, msgLoc, msgExpired, nextMsgId, failHandled, panicSeen,
       consuming
     >>

Terminated ==
  /\ shutdownPhase = "done"
  /\ UNCHANGED vars

----------------------------------------------------------------------------
Next ==
  \/ AddConsumer
  \/ InitConsumer
  \/ InitConsumerEmpty
  \/ AddConsumerAfterStartRejected
  \/ PubDialSuccess
  \/ PubInitSuccess
  \/ PubConnLost
  \/ ConsInitSuccess
  \/ ConsChannelLost
  \/ ConsReconnect
  \/ ConsConnLost
  \/ PublishEnsureConnected
  \/ PublishStart
  \/ SkipStaleConfirm
  \/ PublishConfirmAck
  \/ PublishCancelLeavesConfirm
  \/ PublishConfirmNack
  \/ Deliver
  \/ HandleSuccess
  \/ HandleErrorNoRetry
  \/ HandleRetryable
  \/ HandlePermanentFail
  \/ HandlePanic
  \/ HandleAfterRequeueSuccess
  \/ HandleAfterRequeueFail
  \/ HandleAfterRequeueNoRetry
  \/ DelayExpire
  \/ MarkExpired
  \/ ShutdownStartDrain
  \/ ShutdownCloseConsumers
  \/ Terminated

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
ClosedNeverReady ==
  /\ pubState = "Closed" => [](pubState = "Closed")
  /\ consState = "Closed" => [](consState = "Closed")

AllRegisteredConsumersStarted ==
  consumersStarted => startedWorkers = registered

FailedMessagesStayFailed ==
  [](\A m \in MessageIds :
       failHandled[m] =>
         /\ msgLoc[m] = "Failed"
         /\ [](msgLoc[m] = "Failed"))

SuccessfulHandleRemovesMessage ==
  \A m \in MessageIds : msgLoc[m] = "Done" => [](msgLoc[m] = "Done")

PanicDoesNotRedeliver ==
  [](\A m \in MessageIds :
       panicSeen[m] => msgLoc[m] \in {"Dropped", "Failed", "Unacked"})

PublishSuccessImpliesQueued ==
  lastPublishAcked =>
    lastPublishId # NoMsg /\ msgLoc[lastPublishId] # "Unpublished"

Safety ==
  /\ TypeOK
  /\ AllRegisteredConsumersStarted
  /\ PublishSuccessImpliesQueued

=============================================================================
)
