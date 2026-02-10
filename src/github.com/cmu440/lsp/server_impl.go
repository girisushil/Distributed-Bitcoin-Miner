// Contains the implementation of a LSP server.
package lsp

import (
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/cmu440/lspnet"
)

// max size for a UDP packet buffer.
const maxPacketSizeBytesS = 2048

// represents message received from the network.
type serverInboundEvent struct {
	remoteAddress *lspnet.UDPAddr
	message       Message
}

// request to write data to a specific connection, sequenced by a write order.
type serverWriteRequest struct {
	connectionID int
	payload      []byte
	writeOrder   uint64
}

// request from the application to read data from any connection.
type serverReadRequest struct{ responseChannel chan serverReadResponse }

// result of a read operation, including the connection ID.
type serverReadResponse struct {
	connectionID int
	payload      []byte
	err          error
}

// a request to close a specific client connection.
type serverCloseConnectionRequest struct {
	connectionID   int
	lastWriteOrder uint64
}

// a request to shut down the entire server.
type serverCloseAllRequest struct{ responseChannel chan error }

// event triggered by the epoch ticker for periodic tasks.
type serverEpochTick struct{}

// a request to get the next sequential write order number for a connection.
type serverWriteOrderRequest struct {
	connectionID    int
	responseChannel chan uint64
}

// connectionState holds all the state for a single client connection.
type connectionState struct {
	connectionID              int
	remoteAddress             *lspnet.UDPAddr
	initialSequenceNumber     int
	expectedSequenceNumber    int            // The sequence number of the next expected in-order data message.
	outOfOrderBuffer          map[int][]byte // Buffer for received data messages that are out of sequence.
	lastInOrderSequenceNumber int
	nextSequenceNumberToSend  int
	inFlightMessages          map[int][]byte // Msqessages sent but not yet acknowledged.
	sendQueue                 [][]byte       // Payloads waiting to be sent, ordered correctly.
	retransmissionBackoff     map[int]int    // Exponential backoff counter for retransmissions.
	lastTransmissionEpoch     map[int]int    // Epoch number of the last transmission for each message.
	nextWriteOrderToProcess   uint64
	pendingWrites             map[uint64][]byte // Out-of-order write requests from the application.
	awaitingCloseAfterOrder   uint64
	lastIssuedWriteOrder      uint64
	epochsSinceLastMessage    int  // Number of epochs since the last message was received from this client.
	isConnectionLost          bool // Flag indicating the connection is considered lost.
	isClosing                 bool // Flag indicating the connection is in the process of closing.
	isCloseNotified           bool
	isConnectionLostNotified  bool
}
type server struct {
	params                   *Params
	udpListener              *lspnet.UDPConn
	inboundMessageChannel    chan serverInboundEvent
	writeRequestChannel      chan serverWriteRequest
	readRequestChannel       chan serverReadRequest
	closeConnectionChannel   chan serverCloseConnectionRequest
	closeServerChannel       chan serverCloseAllRequest
	epochTickChannel         chan serverEpochTick
	fastEpochTickChannel     chan serverEpochTick
	stopSignalChannel        chan struct{}
	writeOrderRequestChannel chan serverWriteOrderRequest
	pendingWriteDeltaChannel chan int      // Used to increment/decrement the count of pending writes.
	pendingWriteQueryChannel chan chan int // Used to query the current count of pending writes.
	connectionsByID          map[int]*connectionState
	connectionIDByAddress    map[string]int
	nextConnectionID         int
	currentEpoch             int
	isServerClosing          bool                      // Flag indicating the entire server is shutting down.
	anyConnectionLost        bool                      // Tracks if any connection was lost during shutdown.
	pendingReadRequests      []chan serverReadResponse // A queue of channels waiting for data from a Read() call.
	deliveryQueue            []serverReadResponse      // A queue of received data ready to be delivered to the client.
}

// NewServer creates, initiates, and returns a new server. This function should
// NOT block. Instead, it should spawn one or more goroutines (to handle things
// like accepting incoming client connections, triggering epoch events at
// fixed intervals, synchronizing events using a for-select loop like you saw in
// project 0, etc.) and immediately return. It should return a non-nil error if
// there was an error resolving or listening on the specified port number.

// NewServer creates and initializes a new server.
func NewServer(port int, params *Params) (Server, error) {
	if params == nil {
		params = NewParams()
	}
	lspnet.SetMsgShorteningPercent(0)
	lspnet.SetMsgLengtheningPercent(0)

	localAddr, err := lspnet.ResolveUDPAddr("udp", ":"+strconv.Itoa(port))
	if err != nil {
		return nil, err
	}
	udpConn, err := lspnet.ListenUDP("udp", localAddr)
	if err != nil {
		return nil, err
	}

	fastTickInterval := time.Duration(params.EpochMillis/4) * time.Millisecond
	if fastTickInterval <= 0 {
		fastTickInterval = 50 * time.Millisecond
	}

	s := &server{
		params:                   params,
		udpListener:              udpConn,
		connectionsByID:          make(map[int]*connectionState),
		connectionIDByAddress:    make(map[string]int),
		nextConnectionID:         1,
		inboundMessageChannel:    make(chan serverInboundEvent, 1),
		writeRequestChannel:      make(chan serverWriteRequest, 1),
		readRequestChannel:       make(chan serverReadRequest, 1),
		closeConnectionChannel:   make(chan serverCloseConnectionRequest, 1),
		closeServerChannel:       make(chan serverCloseAllRequest, 1),
		epochTickChannel:         make(chan serverEpochTick, 1),
		fastEpochTickChannel:     make(chan serverEpochTick, 1),
		stopSignalChannel:        make(chan struct{}),
		writeOrderRequestChannel: make(chan serverWriteOrderRequest, 1),
		pendingWriteDeltaChannel: make(chan int),
		pendingWriteQueryChannel: make(chan chan int),
	}

	go s.handleIncomingPackets()
	go s.ticker(time.Duration(params.EpochMillis)*time.Millisecond, s.epochTickChannel)
	go s.ticker(fastTickInterval, s.fastEpochTickChannel)
	go s.orderer()
	go s.pendingWriteCounter()
	go s.runMainLoop()

	return s, nil
}

func (s *server) Read() (int, []byte, error) {
	responseCh := make(chan serverReadResponse, 1)
	select {
	case <-s.stopSignalChannel:
		return 0, nil, errors.New("server closed")
	case s.readRequestChannel <- serverReadRequest{responseChannel: responseCh}:
	}
	select {
	case response := <-responseCh:
		if response.err != nil {
			return response.connectionID, nil, response.err
		}
		return response.connectionID, response.payload, nil
	}
}

func (s *server) Write(connID int, payload []byte) error {
	select {
	case <-s.stopSignalChannel:
		return errors.New("server closed")
	default:
	}

	// a sequential order number for this write.
	responseChan := make(chan uint64, 1)
	select {
	case s.writeOrderRequestChannel <- serverWriteOrderRequest{connectionID: connID, responseChannel: responseChan}:
	case <-s.stopSignalChannel:
		return errors.New("server closed")
	}
	order := <-responseChan
	if order == 0 {
		return errors.New("connection not found or closed")
	}

	payloadCopy := make([]byte, len(payload))
	copy(payloadCopy, payload)
	request := serverWriteRequest{connectionID: connID, payload: payloadCopy, writeOrder: order}

	// Increment the pending write count.
	select {
	case s.pendingWriteDeltaChannel <- 1:
	case <-s.stopSignalChannel:
		return errors.New("server closed")
	}

	// Send the write request in a new goroutine and decrement the count when done.
	go func(writeReq serverWriteRequest) {
		defer func() {
			select {
			case s.pendingWriteDeltaChannel <- -1:
			case <-s.stopSignalChannel:
			}
		}()
		select {
		case s.writeRequestChannel <- writeReq:
		case <-s.stopSignalChannel:
		}
	}(request)
	return nil
}

func (s *server) CloseConn(connID int) error {
	select {
	case <-s.stopSignalChannel:
		return errors.New("server closed")
	default:
	}
	s.closeConnectionChannel <- serverCloseConnectionRequest{connectionID: connID, lastWriteOrder: 0}
	return nil
}

func (s *server) Close() error {
	// Waiting for all outstanding Write calls to be processed.
	for {
		if s.getPendingWriteCount() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	replyChan := make(chan error, 1)
	select {
	case <-s.stopSignalChannel:
		return nil
	case s.closeServerChannel <- serverCloseAllRequest{responseChannel: replyChan}:
	}
	err := <-replyChan
	close(s.stopSignalChannel)
	return err
}

// --- Goroutines ---

// continously reads the UDP socket and forwards messages to the runMainLoop.
func (s *server) handleIncomingPackets() {
	buffer := make([]byte, maxPacketSizeBytesS)
	for {
		n, addr, err := s.udpListener.ReadFromUDP(buffer)
		if err != nil {
			select {
			case <-s.stopSignalChannel:
			default:
			}
			return
		}
		var msg Message
		if json.Unmarshal(buffer[:n], &msg) != nil {
			continue
		}
		select {
		case s.inboundMessageChannel <- serverInboundEvent{remoteAddress: addr, message: msg}:
		case <-s.stopSignalChannel:
			return
		}
	}
}

// sends a signal on the given channel at regular intervals.
func (s *server) ticker(d time.Duration, c chan serverEpochTick) {
	if d <= 0 {
		return
	}
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			select {
			case c <- serverEpochTick{}:
			default:
			}
		case <-s.stopSignalChannel:
			return
		}
	}
}

// serializes write requests for each connection, assigning unique order numbers.
func (s *server) orderer() {
	for {
		select {
		case request := <-s.writeOrderRequestChannel:
			conn := s.connectionsByID[request.connectionID]
			if conn == nil || conn.remoteAddress == nil || conn.isClosing {
				request.responseChannel <- 0 // Signal invalid request.
				continue
			}
			conn.lastIssuedWriteOrder++
			request.responseChannel <- conn.lastIssuedWriteOrder
		case <-s.stopSignalChannel:
			return
		}
	}
}

// tracks the number of Write goroutines that are currently active.
func (s *server) pendingWriteCounter() {
	count := 0
	for {
		select {
		case delta := <-s.pendingWriteDeltaChannel:
			count += delta
			if count < 0 {
				count = 0
			}
		case replyChan := <-s.pendingWriteQueryChannel:
			replyChan <- count
		case <-s.stopSignalChannel:
			return
		}
	}
}

// main loop for the server, coordinating all connections.
func (s *server) runMainLoop() {
	var closeReplyChannel chan error
	for {
		select {
		case event := <-s.inboundMessageChannel:
			s.processClientMessage(event)
			s.deliverQueuedData()

		case writeReq := <-s.writeRequestChannel:
			conn := s.connectionsByID[writeReq.connectionID]
			if conn != nil && conn.remoteAddress != nil && !conn.isConnectionLost {
				if s.processWriteRequest(conn, writeReq) {
					s.sendFromSlidingWindow(conn)
				}
			}

		case readReq := <-s.readRequestChannel:
			s.pendingReadRequests = append(s.pendingReadRequests, readReq.responseChannel)
			s.deliverQueuedData()

		case closeReq := <-s.closeConnectionChannel:
			conn := s.connectionsByID[closeReq.connectionID]
			if conn != nil {
				if closeReq.lastWriteOrder == 0 {
					closeReq.lastWriteOrder = conn.lastIssuedWriteOrder
				}
				if closeReq.lastWriteOrder > conn.awaitingCloseAfterOrder {
					conn.awaitingCloseAfterOrder = closeReq.lastWriteOrder
				}
				conn.isClosing = true
				s.attemptFinishConnectionClose(conn)
			}

		case closeServerReq := <-s.closeServerChannel:
			s.isServerClosing = true
			closeReplyChannel = closeServerReq.responseChannel
			for _, conn := range s.connectionsByID {
				conn.isClosing = true
				conn.awaitingCloseAfterOrder = conn.lastIssuedWriteOrder
				s.retransmitAll(conn)
			}

		case <-s.epochTickChannel:
			s.currentEpoch++
			s.processEpochEvent()

		case <-s.fastEpochTickChannel:
			// During global shutdown, use the fast ticker to retransmit more frequently.
			// This helps ensure all messages are delivered before the server closes.
			if s.isServerClosing {
				for _, conn := range s.connectionsByID {
					s.retransmitAll(conn)
				}
			}
		}

		if s.isServerClosing && s.attemptFinishServerClose(closeReplyChannel) {
			return // Server close complete.
		}
	}
}

// Helper Functions

// queries the pendingWriteCounter goroutine for the current count.
func (s *server) getPendingWriteCount() int {
	replyChan := make(chan int, 1)
	select {
	case s.pendingWriteQueryChannel <- replyChan:
		return <-replyChan
	case <-s.stopSignalChannel:
		return 0
	}
}

// processes a message received from a client.
func (s *server) processClientMessage(event serverInboundEvent) {
	messageType := event.message.Type

	// Handle new connection requests.
	if messageType == MsgConnect {
		if s.isServerClosing {
			return //Do not accept new connections during shutdown.
		}
		addrStr := event.remoteAddress.String()
		// Check if this is a resent connect message for an existing connection.
		if id, exists := s.connectionIDByAddress[addrStr]; exists {
			if oldConn := s.connectionsByID[id]; oldConn != nil && !oldConn.isConnectionLost {
				oldConn.epochsSinceLastMessage = 0
				_ = s.sendMessage(event.remoteAddress, NewAck(id, event.message.SeqNum))
				return
			}
		}
		// Create a new connection state.
		id := s.nextConnectionID
		s.nextConnectionID++
		conn := &connectionState{
			connectionID:              id,
			remoteAddress:             event.remoteAddress,
			initialSequenceNumber:     event.message.SeqNum,
			expectedSequenceNumber:    event.message.SeqNum + 1,
			lastInOrderSequenceNumber: event.message.SeqNum,
			outOfOrderBuffer:          make(map[int][]byte),
			nextSequenceNumberToSend:  1,
			inFlightMessages:          make(map[int][]byte),
			retransmissionBackoff:     make(map[int]int),
			lastTransmissionEpoch:     make(map[int]int),
			nextWriteOrderToProcess:   1,
			pendingWrites:             make(map[uint64][]byte),
		}
		s.connectionsByID[id] = conn
		s.connectionIDByAddress[addrStr] = id
		_ = s.sendMessage(event.remoteAddress, NewAck(id, event.message.SeqNum))
		return
	}

	// find the corresponding connection for other message types.
	conn := s.connect(event.remoteAddress, event.message.ConnID)
	if conn == nil {
		return
	}
	conn.epochsSinceLastMessage = 0
	if conn.isConnectionLost {
		conn.isConnectionLost = false
		conn.isConnectionLostNotified = false
	}

	switch messageType { // Handle different message types.
	case MsgData:
		size, payload := event.message.Size, event.message.Payload
		if len(payload) < size || event.message.Checksum != CalculateChecksum(conn.connectionID, event.message.SeqNum, size, payload[:size]) {
			return
		}
		_ = s.sendMessage(conn.remoteAddress, NewAck(conn.connectionID, event.message.SeqNum))

		if event.message.SeqNum >= conn.expectedSequenceNumber {
			payloadCopy := make([]byte, size)
			copy(payloadCopy, payload[:size])
			conn.outOfOrderBuffer[event.message.SeqNum] = payloadCopy
		} // Ignore duplicates and old messages.

		// Deliver all in-order messages
		advanced := false
		for {
			p, found := conn.outOfOrderBuffer[conn.expectedSequenceNumber]
			if !found {
				break
			}
			delete(conn.outOfOrderBuffer, conn.expectedSequenceNumber)
			s.deliveryQueue = append(s.deliveryQueue, serverReadResponse{connectionID: conn.connectionID, payload: p})
			conn.lastInOrderSequenceNumber = conn.expectedSequenceNumber
			conn.expectedSequenceNumber++
			advanced = true
		}
		if advanced {
			_ = s.sendMessage(conn.remoteAddress, NewCAck(conn.connectionID, conn.lastInOrderSequenceNumber))
		}
	case MsgAck:
		if event.message.SeqNum > 0 {
			delete(conn.inFlightMessages, event.message.SeqNum)
			delete(conn.retransmissionBackoff, event.message.SeqNum)
			delete(conn.lastTransmissionEpoch, event.message.SeqNum)
			s.sendFromSlidingWindow(conn)
			s.attemptFinishConnectionClose(conn)
		}
	case MsgCAck:
		upToSeqNum := event.message.SeqNum
		for seq := range conn.inFlightMessages {
			if seq <= upToSeqNum {
				delete(conn.inFlightMessages, seq)
				delete(conn.retransmissionBackoff, seq)
				delete(conn.lastTransmissionEpoch, seq)
			}
		}
		s.sendFromSlidingWindow(conn)
		s.attemptFinishConnectionClose(conn)
	}
}

// handles periodic tasks for all connections on each epoch tick.
func (s *server) processEpochEvent() {
	for _, conn := range s.connectionsByID {
		conn.epochsSinceLastMessage++
		if s.params.EpochLimit > 0 && conn.epochsSinceLastMessage >= s.params.EpochLimit {
			if len(s.pendingReadRequests) > 0 && !conn.isConnectionLost && len(conn.inFlightMessages) == 0 && len(conn.sendQueue) == 0 && len(conn.outOfOrderBuffer) == 0 {
				conn.isConnectionLost = true
			}
			if conn.isConnectionLost && !conn.isConnectionLostNotified {
				s.deliveryQueue = append(s.deliveryQueue, serverReadResponse{connectionID: conn.connectionID, err: errors.New("connection lost")})
				conn.isConnectionLostNotified = true
				s.deliverQueuedData()
			}
		}

		if conn.remoteAddress == nil {
			continue // Connection has been closed.
		}

		// Retransmit unacknowledged messages.
		for seq, payload := range conn.inFlightMessages {
			backoffInterval := conn.retransmissionBackoff[seq]
			if backoffInterval == 0 {
				backoffInterval = 1
			}
			if s.isServerClosing {
				backoffInterval = 1 // Retransmit every epoch during shutdown.
			}
			if s.currentEpoch-conn.lastTransmissionEpoch[seq] >= backoffInterval {
				_ = s.sendMessage(conn.remoteAddress, NewData(conn.connectionID, seq, len(payload), payload, CalculateChecksum(conn.connectionID, seq, len(payload), payload)))
				conn.lastTransmissionEpoch[seq] = s.currentEpoch
				nextBackoffInterval := backoffInterval * 2
				if maxInterval := s.params.MaxBackOffInterval; maxInterval > 0 && nextBackoffInterval > maxInterval {
					nextBackoffInterval = maxInterval
				}
				conn.retransmissionBackoff[seq] = nextBackoffInterval
			}
		}

		// Send a keep alive ACK if the connection is idle.
		if len(conn.inFlightMessages) == 0 && len(conn.sendQueue) == 0 && !conn.isClosing {
			_ = s.sendMessage(conn.remoteAddress, NewAck(conn.connectionID, 0))
		}

		s.sendFromSlidingWindow(conn)
	}
}

// adds a write request to the connection's send queue
func (s *server) processWriteRequest(conn *connectionState, writeReq serverWriteRequest) bool {
	if conn == nil || conn.isClosing {
		return false
	}
	appendedToQueue := false
	if writeReq.writeOrder == conn.nextWriteOrderToProcess {
		conn.sendQueue = append(conn.sendQueue, writeReq.payload)
		appendedToQueue = true
		conn.nextWriteOrderToProcess++
		for {
			p, ok := conn.pendingWrites[conn.nextWriteOrderToProcess]
			if !ok {
				break
			}
			delete(conn.pendingWrites, conn.nextWriteOrderToProcess)
			conn.sendQueue = append(conn.sendQueue, p)
			conn.nextWriteOrderToProcess++
		}
	} else if writeReq.writeOrder > conn.nextWriteOrderToProcess {
		conn.pendingWrites[writeReq.writeOrder] = writeReq.payload
	}
	return appendedToQueue
}

// sends messages for a connection using slifinding window protocol.
func (s *server) sendFromSlidingWindow(conn *connectionState) {
	if conn == nil || conn.remoteAddress == nil {
		return
	}
	windowCapacity := s.params.WindowSize
	if maxUnacked := s.params.MaxUnackedMessages; maxUnacked > 0 && windowCapacity > maxUnacked {
		windowCapacity = maxUnacked
	}
	for len(conn.inFlightMessages) < windowCapacity && len(conn.sendQueue) > 0 {
		payload := conn.sendQueue[0]
		conn.sendQueue = conn.sendQueue[1:]

		seq := conn.nextSequenceNumberToSend
		conn.nextSequenceNumberToSend++
		checksum := CalculateChecksum(conn.connectionID, seq, len(payload), payload)
		_ = s.sendMessage(conn.remoteAddress, NewData(conn.connectionID, seq, len(payload), payload, checksum))

		conn.inFlightMessages[seq] = payload
		conn.lastTransmissionEpoch[seq] = s.currentEpoch
		conn.retransmissionBackoff[seq] = 1
	}
}

// checks if a specific connection can be fully closed.
func (s *server) attemptFinishConnectionClose(conn *connectionState) {
	if conn == nil || !conn.isClosing || conn.remoteAddress == nil {
		return
	}
	// Close the connection if all conditions are met.
	if len(conn.inFlightMessages) == 0 && len(conn.sendQueue) == 0 && len(conn.pendingWrites) == 0 && conn.nextWriteOrderToProcess > conn.awaitingCloseAfterOrder {
		if !conn.isCloseNotified {
			if _, exists := conn.outOfOrderBuffer[conn.expectedSequenceNumber]; !exists {
				s.deliveryQueue = append(s.deliveryQueue, serverReadResponse{connectionID: conn.connectionID, err: errors.New("connection closed")})
				conn.isCloseNotified = true
				s.deliverQueuedData()
			}
		}
		delete(s.connectionIDByAddress, conn.remoteAddress.String())
		conn.remoteAddress = nil // Mark as closed.
	}
}

// checks if all connections are closed to finalize server shutdown.
func (s *server) attemptFinishServerClose(replyChannel chan error) bool {
	if replyChannel == nil {
		return false
	}
	allDone := true
	for _, conn := range s.connectionsByID {
		s.attemptFinishConnectionClose(conn)
		if conn.remoteAddress != nil {
			allDone = false // At least one connection is still active.
		}
		if conn.isConnectionLost {
			s.anyConnectionLost = true
		}
	}
	if allDone {
		_ = s.udpListener.Close()
		var err error
		if s.anyConnectionLost {
			err = errors.New("one or more connections lost")
		}
		replyChannel <- err
		return true
	}
	return false
}

// re-sends all messages for a connection.
func (s *server) retransmitAll(conn *connectionState) {
	if conn == nil || conn.remoteAddress == nil {
		return
	}
	for seq, payload := range conn.inFlightMessages {
		checksum := CalculateChecksum(conn.connectionID, seq, len(payload), payload)
		_ = s.sendMessage(conn.remoteAddress, NewData(conn.connectionID, seq, len(payload), payload, checksum))
	}
}

// finds a connection by address or ID
func (s *server) connect(addr *lspnet.UDPAddr, id int) *connectionState {
	// First, try to find by address.
	if addr != nil {
		if cid, exists := s.connectionIDByAddress[addr.String()]; exists {
			if conn, exists2 := s.connectionsByID[cid]; exists2 {
				return conn
			}
		}
	}
	// Next, try to find by ID and update address if provided.
	if conn, exists := s.connectionsByID[id]; exists {
		if addr != nil {
			// Update the address mapping.
			if conn.remoteAddress != nil && conn.remoteAddress.String() != addr.String() {
				delete(s.connectionIDByAddress, conn.remoteAddress.String())
			}
			conn.remoteAddress = addr
			s.connectionIDByAddress[addr.String()] = conn.connectionID
		}
		return conn
	}
	return nil
}

// matches pending read requests with available data and delivers it.
func (s *server) deliverQueuedData() {
	for len(s.deliveryQueue) > 0 && len(s.pendingReadRequests) > 0 {
		readChannel, item := s.pendingReadRequests[0], s.deliveryQueue[0]
		s.pendingReadRequests, s.deliveryQueue = s.pendingReadRequests[1:], s.deliveryQueue[1:]
		readChannel <- item
	}
}

// marshals and sends a message to a specific UDP address.
func (s *server) sendMessage(addr *lspnet.UDPAddr, message *Message) error {
	bytes, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = s.udpListener.WriteToUDP(bytes, addr)
	return err
}
