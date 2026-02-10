// Contains the implementation of a LSP client.

package lsp

import (
	"encoding/json"
	"errors"
	"syscall"
	"time"

	"github.com/cmu440/lspnet"
)

// the maximum size for a UDP packet buffer.
const maxPacketSizeBytes = 2048

// represents message received from the network.
type clientInboundEvent struct{ message Message }

// request from the application to write data, sequenced by a write order.
type clientWriteRequest struct {
	payload    []byte
	writeOrder uint64
}

// request from the application to read data.
type clientReadRequest struct{ responseChannel chan clientReadResponse }

// result of a read operation, either the data payload or an error.
type clientReadResponse struct {
	payload []byte
	err     error
}

// request to close the client connection.
type clientCloseRequest struct{ responseChannel chan error }

// event triggered by the epoch ticker for periodic tasks like retransmissions.
type clientEpochTick struct{}

// request to get the next sequential write order number to maintain write order.
type clientWriteOrderRequest struct{ responseChannel chan uint64 }

// client manages the state and logic for a single client connection.
type client struct {
	params                       *Params
	udpConnection                *lspnet.UDPConn
	connectionID                 int
	initialSequenceNumber        int
	expectedSequenceNumber       int
	nextSequenceNumberToSend     int
	inFlightMessages             map[int][]byte // Messages sent but not yet acknowledged, keyed by sequence number.
	sendQueue                    [][]byte       // Payloads waiting to be sent, ordered correctly by the application.
	retransmissionBackoff        map[int]int    // Exponential backoff counter for retransmissions, keyed by sequence number.
	lastTransmissionEpoch        map[int]int    // Epoch number of the last transmission for each on way message.
	nextWriteOrderToProcess      uint64
	pendingWrites                map[uint64][]byte // Out-of-order write requests from the application, keyed by write order.
	outOfOrderBuffer             map[int][]byte    // Buffer for received data messages that are out of sequence.
	lastInOrderSequenceNumber    int
	currentEpoch                 int // Counter for epoch ticks, used for timeouts and retransmissions.
	epochsSinceLastMessage       int // Number of epochs since the last message was received from the server.
	isConnectionLost             bool
	isConnectionLostNotified     bool
	isClosing                    bool
	isCloseNotified              bool
	hasEstablishedConnection     bool
	inboundMessageChannel        chan clientInboundEvent
	writeRequestChannel          chan clientWriteRequest
	readRequestChannel           chan clientReadRequest
	closeRequestChannel          chan clientCloseRequest
	epochTickChannel             chan clientEpochTick
	stopSignalChannel            chan struct{} // Signals all goroutines to terminate.
	writeOrderRequestChannel     chan clientWriteOrderRequest
	connectionEstablishedChannel chan struct{}             // Closed when the connection is successfully established.
	pendingReadRequests          []chan clientReadResponse // A queue of channels waiting for data from a Read() call.
	deliveryQueue                []clientReadResponse      // A queue of received data ready to be delivered to the application.
}

// NewClient creates, initiates, and returns a new client. This function
// should return after a connection with the server has been established
// (i.e., the client has received an Ack message from the server in response
// to its connection request), and should return a non-nil error if a
// connection could not be made (i.e., if after K epochs, the client still
// hasn't received an Ack message from the server in response to its K
// connection requests).
//
// initialSeqNum is an int representing the Initial Sequence Number (ISN) this
// client must use. You may assume that sequence numbers do not wrap around.
//
// hostport is a colon-separated string identifying the server's host address
// and port number (i.e., "localhost:9999").

// NewClient creates and initializes a new LSP client.
func NewClient(hostport string, initialSeqNum int, params *Params) (Client, error) {
	if params == nil {
		params = NewParams()
	}
	remoteAddr, err := lspnet.ResolveUDPAddr("udp", hostport)
	if err != nil {
		return nil, err
	}
	udpConn, err := lspnet.DialUDP("udp", nil, remoteAddr)
	if err != nil {
		return nil, err
	}

	c := &client{
		params:                       params,
		udpConnection:                udpConn,
		initialSequenceNumber:        initialSeqNum,
		expectedSequenceNumber:       1,
		nextSequenceNumberToSend:     initialSeqNum + 1,
		inFlightMessages:             make(map[int][]byte),
		retransmissionBackoff:        make(map[int]int),
		lastTransmissionEpoch:        make(map[int]int),
		outOfOrderBuffer:             make(map[int][]byte),
		nextWriteOrderToProcess:      1,
		pendingWrites:                make(map[uint64][]byte),
		inboundMessageChannel:        make(chan clientInboundEvent, 1),
		writeRequestChannel:          make(chan clientWriteRequest, 1),
		readRequestChannel:           make(chan clientReadRequest, 1),
		closeRequestChannel:          make(chan clientCloseRequest, 1),
		epochTickChannel:             make(chan clientEpochTick, 1),
		stopSignalChannel:            make(chan struct{}),
		writeOrderRequestChannel:     make(chan clientWriteOrderRequest, 1),
		connectionEstablishedChannel: make(chan struct{}),
	}

	// Start concurrent goroutines to handle different aspects of the client.
	go c.handleIncomingPackets()     // Reads incoming UDP packets.
	go c.ticker()                    // Generates periodic epoch ticks.
	go c.sequenceWriteRequests()     // Manages the sequencing of application writes.
	go c.handleConnectionHandshake() // Handles the initial connection handshake and retries.
	go c.runMainLoop()               // The main loop that coordinates all client activities.

	// timeout for the initial connection attempt.
	epochLimit := params.EpochLimit
	if epochLimit <= 0 {
		epochLimit = 2
	}
	timeout := time.NewTimer(time.Duration(params.EpochMillis*(epochLimit*4)) * time.Millisecond)
	defer timeout.Stop()

	select {
	case <-c.connectionEstablishedChannel:
		return c, nil
	case <-timeout.C:
		close(c.stopSignalChannel)
		_ = c.udpConnection.Close()
		return nil, errors.New("connect timeout")
	}
}

func (c *client) ConnID() int { return c.connectionID }

// blocks until a message is available or the connection is closed.
func (c *client) Read() ([]byte, error) {
	responseCh := make(chan clientReadResponse, 1)
	select {
	case <-c.stopSignalChannel:
		return nil, errors.New("client closed")
	case c.readRequestChannel <- clientReadRequest{responseChannel: responseCh}:
	}
	select {
	case response := <-responseCh:
		if response.err != nil {
			return nil, response.err
		}
		return response.payload, nil
	case <-c.stopSignalChannel:
		return nil, errors.New("client closed")
	}
}

// Write sends a payload to the server
func (c *client) Write(payload []byte) error {
	select {
	case <-c.stopSignalChannel:
		return errors.New("client closed")
	default:
	}

	// Request a sequential order number to ensure writes are processed in the correct order.
	orderResponseChan := make(chan uint64, 1)
	select {
	case c.writeOrderRequestChannel <- clientWriteOrderRequest{responseChannel: orderResponseChan}:
	case <-c.stopSignalChannel:
		return errors.New("client closed")
	}
	order := <-orderResponseChan

	// Create a copy of the payload to prevent race conditions
	payloadCopy := make([]byte, len(payload))
	copy(payloadCopy, payload)
	request := clientWriteRequest{payload: payloadCopy, writeOrder: order}

	// Send the write request to the runMainLoop in a new goroutine to avoid blocking the caller.
	go func(writeReq clientWriteRequest) {
		select {
		case c.writeRequestChannel <- writeReq:
		case <-c.stopSignalChannel:
		}
	}(request)
	return nil
}

// Close gracefully shuts down the connection.
func (c *client) Close() error {
	replyChan := make(chan error, 1)
	select {
	case c.closeRequestChannel <- clientCloseRequest{responseChannel: replyChan}:
	case <-c.stopSignalChannel:
		return nil
	}
	err := <-replyChan
	close(c.stopSignalChannel)
	return err
}

// continuously reads from the UDP socket and forwards parsed messages to the runMainLoop.
func (c *client) handleIncomingPackets() {
	buffer := make([]byte, maxPacketSizeBytes)
	for {
		n, err := c.udpConnection.Read(buffer)
		if err != nil {
			select {
			case <-c.stopSignalChannel:
				return // Client is closing
			default:
				// Handle network errors
				if errors.Is(err, syscall.ECONNREFUSED) {
					continue
				}
				return
			}
		}
		var msg Message
		if json.Unmarshal(buffer[:n], &msg) != nil {
			continue
		}
		select {
		case c.inboundMessageChannel <- clientInboundEvent{message: msg}:
		case <-c.stopSignalChannel:
			return
		}
	}
}

// sends a signal on the epoch channel at regular intervals defined by Params.
func (c *client) ticker() {
	if c.params.EpochMillis <= 0 {
		return
	}
	tick := time.NewTicker(time.Duration(c.params.EpochMillis) * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			select {
			case c.epochTickChannel <- clientEpochTick{}:
			default:
			}
		case <-c.stopSignalChannel:
			return
		}
	}
}

// serializes write requests from the server by assigning a unique, sequential order number to each.
func (c *client) sequenceWriteRequests() {
	var nextOrderNumber uint64 = 1
	for {
		select {
		case request := <-c.writeOrderRequestChannel:
			request.responseChannel <- nextOrderNumber
			nextOrderNumber++
		case <-c.stopSignalChannel:
			return
		}
	}
}

// repeatedly sends a connect message until the connection is established.
func (c *client) handleConnectionHandshake() {
	interval := time.Duration(c.params.EpochMillis/4) * time.Millisecond
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	_ = c.sendMessage(NewConnect(c.initialSequenceNumber))

	for {
		select {
		case <-c.connectionEstablishedChannel:
			return
		case <-c.stopSignalChannel:
			return
		case <-ticker.C:
			select {
			case <-c.connectionEstablishedChannel:
				return
			default:
				_ = c.sendMessage(NewConnect(c.initialSequenceNumber))
			}
		}
	}
}

// main loop for the client, coordinating all state changes and actions.
func (c *client) runMainLoop() {
	var closeReplyChannel chan error
	for {
		select {
		case event := <-c.inboundMessageChannel:
			c.processServerMessage(event.message)
			c.deliverQueuedData()

		case writeReq := <-c.writeRequestChannel:
			if c.processWriteRequest(writeReq) {
				c.sendFromSlidingWindow()
			}

		case readReq := <-c.readRequestChannel:
			c.pendingReadRequests = append(c.pendingReadRequests, readReq.responseChannel)
			c.deliverQueuedData()

		case closeReq := <-c.closeRequestChannel:
			c.isClosing = true
			closeReplyChannel = closeReq.responseChannel

		case <-c.epochTickChannel:
			c.currentEpoch++
			c.processEpochEvent()
		}

		if c.isClosing && c.finalizeClose(closeReplyChannel) {
			return // Close is complete
		}
	}
}

// Helper Functions

// processes a message received from the server.
func (c *client) processServerMessage(message Message) {
	c.epochsSinceLastMessage = 0 // Reset epoch counter on any message from server.
	if c.connectionID != 0 && c.isConnectionLost {
		c.isConnectionLost = false
		c.isConnectionLostNotified = false
	}

	switch message.Type {
	case MsgData:
		// Ignore messages for other connections.
		if c.connectionID != 0 && message.ConnID != c.connectionID {
			return
		}
		// Validating message payload and checksum.
		size, payload := message.Size, message.Payload
		if len(payload) < size || message.Checksum != CalculateChecksum(message.ConnID, message.SeqNum, size, payload[:size]) {
			return
		}
		// acknowledge received data messages.
		_ = c.sendMessage(NewAck(message.ConnID, message.SeqNum))

		// Buffer the message if it's out of order.
		if message.SeqNum >= c.expectedSequenceNumber {
			payloadCopy := make([]byte, size)
			copy(payloadCopy, payload[:size])
			c.outOfOrderBuffer[message.SeqNum] = payloadCopy
		}

		// Process any newly in-order messages from the buffer.
		advanced := false
		for {
			payload, found := c.outOfOrderBuffer[c.expectedSequenceNumber]
			if !found {
				break
			}
			delete(c.outOfOrderBuffer, c.expectedSequenceNumber)
			c.deliveryQueue = append(c.deliveryQueue, clientReadResponse{payload: payload})
			c.lastInOrderSequenceNumber = c.expectedSequenceNumber
			c.expectedSequenceNumber++
			advanced = true
		}
		// Send a cumulative ACK if we have advanced the sequence.
		if advanced && c.connectionID != 0 {
			_ = c.sendMessage(NewCAck(c.connectionID, c.lastInOrderSequenceNumber))
		}

	case MsgAck:
		// This is the ACK for our connection request.
		if c.connectionID == 0 {
			if message.SeqNum == c.initialSequenceNumber && message.ConnID > 0 {
				c.connectionID = message.ConnID
				// Signal that the connection is established.
				if !c.hasEstablishedConnection {
					c.hasEstablishedConnection = true
					close(c.connectionEstablishedChannel)
				}
			}
			return
		}
		if message.ConnID != c.connectionID {
			return
		}
		if message.SeqNum > 0 {
			delete(c.inFlightMessages, message.SeqNum)
			c.sendFromSlidingWindow()
		}

	case MsgCAck: // Cumulative ACK
		if c.connectionID == 0 || message.ConnID != c.connectionID {
			return
		}
		// Remove all acknowledged messages
		upToSeqNum := message.SeqNum
		for seq := range c.inFlightMessages {
			if seq <= upToSeqNum {
				delete(c.inFlightMessages, seq)
			}
		}
		c.sendFromSlidingWindow()
	}
}

// periodic tasks like checking for connection loss and retransmitting messages.
func (c *client) processEpochEvent() {
	// resend the connection request.
	if c.connectionID == 0 {
		_ = c.sendMessage(NewConnect(c.initialSequenceNumber))
		return
	}
	// Check if the connection has timed out.
	c.epochsSinceLastMessage++
	if c.params.EpochLimit > 0 && c.epochsSinceLastMessage >= c.params.EpochLimit {
		if !c.isConnectionLost {
			c.isConnectionLost = true
		}
		// Notify about the lost connection.
		if !c.isConnectionLostNotified {
			if _, exists := c.outOfOrderBuffer[c.expectedSequenceNumber]; !exists {
				c.deliveryQueue = append(c.deliveryQueue, clientReadResponse{err: errors.New("connection lost")})
				c.isConnectionLostNotified = true
				c.deliverQueuedData()
			}
		}
	}

	// Retransmit unacknowledged messages with exponential backoff.
	dataWasSent := false
	for seq, payload := range c.inFlightMessages {
		backoffInterval := c.retransmissionBackoff[seq]
		if backoffInterval == 0 {
			backoffInterval = 1
		}
		if c.currentEpoch-c.lastTransmissionEpoch[seq] >= backoffInterval {
			_ = c.sendMessage(NewData(c.connectionID, seq, len(payload), payload, CalculateChecksum(c.connectionID, seq, len(payload), payload)))
			c.lastTransmissionEpoch[seq] = c.currentEpoch

			// Increase backoff for next time.
			nextBackoffInterval := backoffInterval * 2
			if maxInterval := c.params.MaxBackOffInterval; maxInterval > 0 && nextBackoffInterval > maxInterval {
				nextBackoffInterval = maxInterval
			}
			c.retransmissionBackoff[seq] = nextBackoffInterval
			dataWasSent = true
		}
	}

	// if no data then send a keep alive ACK.
	if !dataWasSent && len(c.inFlightMessages) == 0 && !c.isConnectionLost {
		_ = c.sendMessage(NewAck(c.connectionID, 0))
	}

	c.sendFromSlidingWindow()
}

// adds a write request to the send queue if it's in order
func (c *client) processWriteRequest(writeReq clientWriteRequest) bool {
	appendedToQueue := false
	// If the write is in order, add it and any subsequent pending writes to the send queue.
	if writeReq.writeOrder == c.nextWriteOrderToProcess {
		c.sendQueue = append(c.sendQueue, writeReq.payload)
		appendedToQueue = true
		c.nextWriteOrderToProcess++
		for {
			payload, found := c.pendingWrites[c.nextWriteOrderToProcess]
			if !found {
				break
			}
			delete(c.pendingWrites, c.nextWriteOrderToProcess)
			c.sendQueue = append(c.sendQueue, payload)
			c.nextWriteOrderToProcess++
		}
	} else if writeReq.writeOrder > c.nextWriteOrderToProcess {
		// If the write is out of order, store it in the pending map.
		c.pendingWrites[writeReq.writeOrder] = writeReq.payload
	}
	return appendedToQueue
}

// sends messages using the sliding window protocol.
func (c *client) sendFromSlidingWindow() {
	if c.connectionID == 0 {
		return
	}
	windowCapacity := c.params.WindowSize
	if maxUnacked := c.params.MaxUnackedMessages; maxUnacked > 0 && windowCapacity > maxUnacked {
		windowCapacity = maxUnacked
	}
	for len(c.inFlightMessages) < windowCapacity && len(c.sendQueue) > 0 {
		// Dequeue the next payload.
		payload := c.sendQueue[0]
		c.sendQueue = c.sendQueue[1:]

		// Prepare and send the new data message.
		seq := c.nextSequenceNumberToSend
		c.nextSequenceNumberToSend++
		checksum := CalculateChecksum(c.connectionID, seq, len(payload), payload)
		_ = c.sendMessage(NewData(c.connectionID, seq, len(payload), payload, checksum))

		// Add it to the inflight map for acknowledgment
		c.inFlightMessages[seq] = payload
		c.lastTransmissionEpoch[seq] = c.currentEpoch
		c.retransmissionBackoff[seq] = 1
	}
}

// checks if the conditions to finalize the connection closure are met.
func (c *client) finalizeClose(replyChannel chan error) bool {
	if replyChannel == nil {
		return false
	}
	// If connection is lost, close immediately with an error.
	if c.isConnectionLost {
		_ = c.udpConnection.Close()
		err := errors.New("server lost during client close")
		if !c.isConnectionLostNotified {
			c.deliveryQueue = append(c.deliveryQueue, clientReadResponse{err: err})
			c.deliverQueuedData()
		}
		replyChannel <- err
		return true
	}

	// wait until all outgoing messages are acknowledged.
	if len(c.inFlightMessages) == 0 && len(c.sendQueue) == 0 && len(c.pendingWrites) == 0 {
		if !c.isCloseNotified {
			c.deliveryQueue = append(c.deliveryQueue, clientReadResponse{err: errors.New("connection closed")})
			c.isCloseNotified = true
			c.deliverQueuedData()
		}
		_ = c.udpConnection.Close()
		replyChannel <- nil
		return true
	}
	return false
}

// matches pending read requests with available data in the delivery queue.
func (c *client) deliverQueuedData() {
	for len(c.deliveryQueue) > 0 && len(c.pendingReadRequests) > 0 {
		// Dequeue the read request and the delivery item.
		readChannel, item := c.pendingReadRequests[0], c.deliveryQueue[0]
		c.pendingReadRequests, c.deliveryQueue = c.pendingReadRequests[1:], c.deliveryQueue[1:]

		// Send the result back to the waiting Read() call.
		readChannel <- item
	}
}

// marshals a Message struct to JSON and sends it over the UDP connection.
func (c *client) sendMessage(message *Message) error {
	bytes, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = c.udpConnection.Write(bytes)
	return err
}
