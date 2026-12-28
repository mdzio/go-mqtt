// Copyright (c) 2014 The SurgeMQ Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdzio/go-logging"
	"github.com/mdzio/go-mqtt/message"
	"github.com/mdzio/go-mqtt/sessions"
	"github.com/mdzio/go-mqtt/topics"
)

var log = logging.Get("mqtt")

type (
	// OnCompleteFunc is called, when a publish is completed.
	OnCompleteFunc func(msg, ack message.Message, err error) error
	// OnPublishFunc is called, when a publish message is received.
	OnPublishFunc func(msg *message.PublishMessage) error
)

type stat struct {
	bytes int64
	msgs  int64
}

func (s *stat) increment(n int64) {
	atomic.AddInt64(&s.bytes, n)
	atomic.AddInt64(&s.msgs, 1)
}

var (
	gsvcid uint64 = 0
)

type service struct {
	// The ID of this service, it's not related to the Client ID, just a number that's
	// incremented for every new service.
	id uint64

	// Is this a client or server. It's set by either Connect (client) or
	// HandleConnection (server).
	client bool

	// The number of seconds to keep the connection live if there's no data.
	// If not set then default to 5 mins.
	keepAlive int

	// The number of seconds to wait for the CONNACK message before disconnecting.
	// If not set then default to 2 seconds.
	connectTimeout int

	// The number of seconds to wait for any ACK messages before failing.
	// If not set then default to 20 seconds.
	ackTimeout int

	// The number of times to retry sending a packet if ACK is not received.
	// If no set then default to 3 retries.
	timeoutRetries int

	// Network connection for this service
	conn io.Closer

	// Session manager for tracking all the clients
	sessMgr *sessions.Manager

	// Topics manager for all the client subscriptions
	topicsMgr *topics.Manager

	// sess is the session object for this MQTT session. It keeps track session variables
	// such as ClientId, KeepAlive, Username, etc
	sess *sessions.Session

	// Wait for the various goroutines to finish starting and stopping
	wgStarted sync.WaitGroup
	wgStopped sync.WaitGroup

	// writeMessage mutex - serializes writes to the outgoing buffer.
	wmu sync.Mutex

	// Whether this is service is closed or not.
	closed int64

	// Quit signal for determining when this service should end. If channel is closed,
	// then exit.
	done chan struct{}

	// Size of the in and out buffers. This affects the maximum payload size. If
	// not set, the defaultBufferSize (1024*256) is used.
	bufferSize int64

	// Incoming data buffer. Bytes are read from the connection and put in here.
	in *buffer

	// Outgoing data buffer. Bytes written here are in turn written out to the connection.
	out *buffer

	// onpub is the method that gets added to the topic subscribers list by the
	// processSubscribe() method. When the server finishes the ack cycle for a
	// PUBLISH message, it will call the subscriber, which is this method.
	//
	// For the server, when this method is called, it means there's a message that
	// should be published to the client on the other end of this connection. So we
	// will call publish() to send the message.
	onpub OnPublishFunc

	inStat  stat
	outStat stat

	intmp  []byte
	outtmp []byte

	subs  []interface{}
	qoss  []byte
	rmsgs []*message.PublishMessage

	// onStop is called once when the service stops. The server uses it to remove
	// the service from its internal list so the service can be garbage collected.
	// It is nil for client services.
	//
	// NOTE: Keep this field last. On 32-bit architectures a func value is 4 bytes,
	// and inserting it between other fields would shift the int64 fields below
	// out of 8-byte alignment, causing "unaligned 64-bit atomic operation" panics
	// in stat.increment on ARM.
	onStop func(*service)
}

func (svc *service) start() error {
	var err error

	// Create the incoming ring buffer
	svc.in, err = newBuffer(svc.bufferSize)
	if err != nil {
		return err
	}

	// Create the outgoing ring buffer
	svc.out, err = newBuffer(svc.bufferSize)
	if err != nil {
		return err
	}

	// Initialize the done channel for orderly goroutine shutdown.
	svc.done = make(chan struct{})

	// If this is a server
	if !svc.client {
		// Creat the onPublishFunc so it can be used for published messages
		svc.onpub = func(msg *message.PublishMessage) error {

			// reset retain flag (MQTT-3.3.1-9)
			sr := msg.Retain()
			if sr {
				msg.SetRetain(false)
			}

			if err := svc.publish(msg, nil); err != nil {
				log.Errorf("(%s) Error publishing message: %v", svc.cid(), err)
				return err
			}

			// restore retain flag
			if sr {
				msg.SetRetain(true)
			}
			return nil
		}

		// If this is a recovered session, then add any topics it subscribed before
		topics, qoss, err := svc.sess.Topics()
		if err != nil {
			return err
		}
		for i, t := range topics {
			svc.topicsMgr.Subscribe([]byte(t), qoss[i], &svc.onpub)
		}
	}

	// Processor is responsible for reading messages out of the buffer and processing
	// them accordingly.
	svc.wgStarted.Add(1)
	svc.wgStopped.Add(1)
	go svc.processor()

	// Receiver is responsible for reading from the connection and putting data into
	// a buffer.
	svc.wgStarted.Add(1)
	svc.wgStopped.Add(1)
	go svc.receiver()

	// Sender is responsible for writing data in the buffer into the connection.
	svc.wgStarted.Add(1)
	svc.wgStopped.Add(1)
	go svc.sender()

	// ACK checker is responsible for detecting messages that have been
	// waiting for an acknowledgement longer than ackTimeout.
	if svc.ackTimeout > 0 {
		svc.wgStarted.Add(1)
		svc.wgStopped.Add(1)
		go svc.ackChecker()
	}

	// Wait for all the goroutines to start before returning
	svc.wgStarted.Wait()

	return nil
}

// FIXME: The order of closing here causes panic sometimes. For example, if receiver
// calls this, and closes the buffers, somehow it causes buffer.go:476 to panid.
func (svc *service) stop() {
	defer func() {
		// Let's recover from panic
		if r := recover(); r != nil {
			log.Errorf("(%s) Recovering from panic: %v", svc.cid(), r)
		}
	}()

	doit := atomic.CompareAndSwapInt64(&svc.closed, 0, 1)
	if !doit {
		return
	}

	// Notify the server so it can remove this service from its internal list.
	// This allows the service (and its buffers) to be garbage collected.
	if svc.onStop != nil {
		svc.onStop(svc)
	}

	// Close quit channel, effectively telling all the goroutines it's time to quit
	if svc.done != nil {
		log.Tracef("(%s) Closing service.done", svc.cid())
		close(svc.done)
	}

	// Close the network connection
	if svc.conn != nil {
		log.Tracef("(%s) Closing connection", svc.cid())
		svc.conn.Close()
	}

	svc.in.Close()
	svc.out.Close()

	// Wait for all the goroutines to stop.
	svc.wgStopped.Wait()

	log.Debugf("(%s) Received %d bytes in %d messages", svc.cid(), svc.inStat.bytes, svc.inStat.msgs)
	log.Debugf("(%s) Sent %d bytes in %d messages", svc.cid(), svc.outStat.bytes, svc.outStat.msgs)

	// Unsubscribe from all the topics for this client, only for the server side though
	if !svc.client && svc.sess != nil {
		topics, _, err := svc.sess.Topics()
		if err != nil {
			log.Errorf("(%s) Topics failed: %v", svc.cid(), err)
		} else {
			for _, t := range topics {
				if err := svc.topicsMgr.Unsubscribe([]byte(t), &svc.onpub); err != nil {
					log.Errorf("(%s) Unsubscribing topic %q failed: %v", svc.cid(), t, err)
				}
			}
		}
	}

	// Publish will message if WillFlag is set. Server side only.
	if !svc.client && svc.sess.Cmsg.WillFlag() {
		log.Warningf("(%s) Connection unexpectedly closed, sending will message", svc.cid())
		svc.onPublish(svc.sess.Will)
	}

	// Remove the client topics manager
	if svc.client {
		topics.Unregister(svc.sess.ID())
	}

	// Remove the session from session store if it's suppose to be clean session
	if svc.sess.Cmsg.CleanSession() && svc.sessMgr != nil {
		svc.sessMgr.Del(svc.sess.ID())
	}

	svc.conn = nil
	// Keep svc.in and svc.out referenced (but closed) so that callers can
	// distinguish a closed service via isDone() instead of a nil-pointer
	// panic or a misleading ErrBufferNotReady.
}

func (svc *service) publish(msg *message.PublishMessage, onComplete OnCompleteFunc) error {
	// Assign a session-local packet ID before encoding. Packet IDs only
	// need to be unique per connection, not process-wide.
	if msg.QoS() != message.QosAtMostOnce && msg.PacketID() == 0 {
		msg.SetPacketID(svc.sess.NextPacketID())
	}

	_, err := svc.writeMessage(msg)
	if err != nil {
		return fmt.Errorf("(%s) Error sending %s message: %v", svc.cid(), msg.Name(), err)
	}

	switch msg.QoS() {
	case message.QosAtMostOnce:
		if onComplete != nil {
			return onComplete(msg, nil, nil)
		}

		return nil

	case message.QosAtLeastOnce:
		return svc.sess.Pub1ack.Wait(msg, onComplete)

	case message.QosExactlyOnce:
		return svc.sess.Pub2out.Wait(msg, onComplete)
	}

	return nil
}

func (svc *service) subscribe(msg *message.SubscribeMessage, onComplete OnCompleteFunc, onPublish OnPublishFunc) error {
	if onPublish == nil {
		return fmt.Errorf("onPublish function is nil. No need to subscribe")
	}

	if msg.PacketID() == 0 {
		msg.SetPacketID(svc.sess.NextPacketID())
	}

	_, err := svc.writeMessage(msg)
	if err != nil {
		return fmt.Errorf("(%s) Error sending %s message: %v", svc.cid(), msg.Name(), err)
	}

	var onc OnCompleteFunc = func(msg, ack message.Message, err error) error {
		onComplete := onComplete
		onPublish := onPublish

		if err != nil {
			if onComplete != nil {
				return onComplete(msg, ack, err)
			}
			return err
		}

		sub, ok := msg.(*message.SubscribeMessage)
		if !ok {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Invalid SubscribeMessage received"))
			}
			return nil
		}

		suback, ok := ack.(*message.SubackMessage)
		if !ok {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Invalid SubackMessage received"))
			}
			return nil
		}

		if sub.PacketID() != suback.PacketID() {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Sub and Suback packet ID not the same. %d != %d", sub.PacketID(), suback.PacketID()))
			}
			return nil
		}

		retcodes := suback.ReturnCodes()
		topics := sub.Topics()

		if len(topics) != len(retcodes) {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Incorrect number of return codes received. Expecting %d, got %d", len(topics), len(retcodes)))
			}
			return nil
		}

		var err2 error = nil

		for i, t := range topics {
			c := retcodes[i]

			if c == message.QosFailure {
				err2 = fmt.Errorf("Failed to subscribe to '%s'\n%v", string(t), err2)
			} else {
				svc.sess.AddTopic(string(t), c)
				_, err := svc.topicsMgr.Subscribe(t, c, &onPublish)
				if err != nil {
					err2 = fmt.Errorf("Failed to subscribe to '%s' (%v)\n%v", string(t), err, err2)
				}
			}
		}

		if onComplete != nil {
			return onComplete(msg, ack, err2)
		}

		return err2
	}

	return svc.sess.Suback.Wait(msg, onc)
}

func (svc *service) unsubscribe(msg *message.UnsubscribeMessage, onComplete OnCompleteFunc) error {
	if msg.PacketID() == 0 {
		msg.SetPacketID(svc.sess.NextPacketID())
	}

	_, err := svc.writeMessage(msg)
	if err != nil {
		return fmt.Errorf("(%s) Error sending %s message: %v", svc.cid(), msg.Name(), err)
	}

	var onc OnCompleteFunc = func(msg, ack message.Message, err error) error {
		onComplete := onComplete

		if err != nil {
			if onComplete != nil {
				return onComplete(msg, ack, err)
			}
			return err
		}

		unsub, ok := msg.(*message.UnsubscribeMessage)
		if !ok {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Invalid UnsubscribeMessage received"))
			}
			return nil
		}

		unsuback, ok := ack.(*message.UnsubackMessage)
		if !ok {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Invalid UnsubackMessage received"))
			}
			return nil
		}

		if unsub.PacketID() != unsuback.PacketID() {
			if onComplete != nil {
				return onComplete(msg, ack, fmt.Errorf("Unsub and Unsuback packet ID not the same. %d != %d", unsub.PacketID(), unsuback.PacketID()))
			}
			return nil
		}

		var err2 error = nil

		for _, tb := range unsub.Topics() {
			// Remove all subscribers, which basically it's just this client, since
			// each client has it's own topic tree.
			err := svc.topicsMgr.Unsubscribe(tb, nil)
			if err != nil {
				err2 = fmt.Errorf("%v\n%v", err2, err)
			}

			svc.sess.RemoveTopic(string(tb))
		}

		if onComplete != nil {
			return onComplete(msg, ack, err2)
		}

		return err2
	}

	return svc.sess.Unsuback.Wait(msg, onc)
}

func (svc *service) ping(onComplete OnCompleteFunc) error {
	msg := message.NewPingreqMessage()

	_, err := svc.writeMessage(msg)
	if err != nil {
		return fmt.Errorf("(%s) Error sending %s message: %v", svc.cid(), msg.Name(), err)
	}

	return svc.sess.Pingack.Wait(msg, onComplete)
}

// ackChecker periodically scans all ACK queues for messages that have been
// waiting longer than ackTimeout for their first acknowledgement. Timed-out
// messages are removed from the queue and their onComplete callback is
// invoked with an error, so callers are notified instead of blocking
// indefinitely.
func (svc *service) ackChecker() {
	defer func() {
		// Let's recover from panic
		if r := recover(); r != nil {
			log.Errorf("(%s) Recovering from panic: %v", svc.cid(), r)
		}

		svc.wgStopped.Done()
	}()

	svc.wgStarted.Done()

	maxAge := int64(svc.ackTimeout) * int64(time.Second)
	interval := time.Duration(svc.ackTimeout) * time.Second / 2
	if interval < time.Second {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-svc.done:
			return
		case <-ticker.C:
			svc.checkAckTimeouts(maxAge)
		}
	}
}

// checkAckTimeouts scans all session ACK queues for timed-out messages and
// invokes their onComplete callbacks with a timeout error.
func (svc *service) checkAckTimeouts(maxAge int64) {
	if svc.sess == nil {
		return
	}

	queues := []struct {
		name string
		q    *sessions.Ackqueue
	}{
		{"Pub1ack", svc.sess.Pub1ack},
		{"Pub2in", svc.sess.Pub2in},
		{"Pub2out", svc.sess.Pub2out},
		{"Suback", svc.sess.Suback},
		{"Unsuback", svc.sess.Unsuback},
		{"Pingack", svc.sess.Pingack},
	}

	for _, queue := range queues {
		if queue.q == nil {
			continue
		}
		for _, am := range queue.q.TimedOut(maxAge) {
			log.Warningf("(%s) ACK timeout on %s queue for %s message (packet ID %d) after %d seconds",
				svc.cid(), queue.name, am.Mtype.Name(), am.Pktid, svc.ackTimeout)

			if am.OnComplete != nil {
				if onComplete, ok := am.OnComplete.(OnCompleteFunc); ok && onComplete != nil {
					// Reconstruct the original message for the callback
					msg, err := am.Mtype.New()
					if err == nil {
						_, _ = msg.Decode(am.Msgbuf)
					}
					_ = onComplete(msg, nil, fmt.Errorf("ACK timeout after %d seconds", svc.ackTimeout))
				}
			}
		}
	}
}

func (svc *service) isDone() bool {
	select {
	case <-svc.done:
		return true

	default:
	}

	return false
}

func (svc *service) cid() string {
	return fmt.Sprintf("%d/%s", svc.id, svc.sess.ID())
}
