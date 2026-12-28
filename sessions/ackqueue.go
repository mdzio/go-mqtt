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

package sessions

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/mdzio/go-mqtt/message"
)

var (
	errWaitMessage error = errors.New("Invalid message to wait for ack")
	errAckMessage  error = errors.New("Invalid message for acking")
)

// AckMsg is a message waiting for acknowledge.
type AckMsg struct {
	// Message type of the message waiting for ack
	Mtype message.Type

	// Current state of the ack-waiting message
	State message.Type

	// Packet ID of the message. Every message that require ack'ing must have a valid
	// packet ID. Messages that have message I
	Pktid uint16

	// Slice containing the message bytes
	Msgbuf []byte

	// Slice containing the ack message bytes
	Ackbuf []byte

	// When ack cycle completes, call this function
	OnComplete interface{}

	// timestamp is the Unix nano timestamp when the message was inserted
	// into the queue. Used for ACK timeout detection.
	timestamp int64
}

// Ackqueue is a growing queue implemented based on a ring buffer. As the buffer
// gets full, it will auto-grow.
//
// Ackqueue is used to store messages that are waiting for acks to come back. There
// are a few scenarios in which acks are required.
//   1. Client sends SUBSCRIBE message to server, waits for SUBACK.
//   2. Client sends UNSUBSCRIBE message to server, waits for UNSUBACK.
//   3. Client sends PUBLISH QoS 1 message to server, waits for PUBACK.
//   4. Server sends PUBLISH QoS 1 message to client, waits for PUBACK.
//   5. Client sends PUBLISH QoS 2 message to server, waits for PUBREC.
//   6. Server sends PUBREC message to client, waits for PUBREL.
//   7. Client sends PUBREL message to server, waits for PUBCOMP.
//   8. Server sends PUBLISH QoS 2 message to client, waits for PUBREC.
//   9. Client sends PUBREC message to server, waits for PUBREL.
//   10. Server sends PUBREL message to client, waits for PUBCOMP.
//   11. Client sends PINGREQ message to server, waits for PINGRESP.
type Ackqueue struct {
	size  int64
	mask  int64
	count int64
	head  int64
	tail  int64

	ping AckMsg
	ring []AckMsg
	emap map[uint16]int64

	// free lists the ring positions of holes (removed elements) that can be
	// reused by insert() before falling back to tail.
	free []int64

	ackdone []AckMsg

	mu sync.Mutex
}

func newAckqueue(n int) *Ackqueue {
	m := int64(n)
	if !powerOfTwo64(m) {
		m = roundUpPowerOfTwo64(m)
	}

	return &Ackqueue{
		size:    m,
		mask:    m - 1,
		count:   0,
		head:    0,
		tail:    0,
		ring:    make([]AckMsg, m),
		emap:    make(map[uint16]int64, m),
		free:    make([]int64, 0),
		ackdone: make([]AckMsg, 0),
	}
}

// Wait copies the message into a waiting queue, and waits for the corresponding
// ack message to be received.
func (aq *Ackqueue) Wait(msg message.Message, onComplete interface{}) error {
	aq.mu.Lock()
	defer aq.mu.Unlock()

	switch msg := msg.(type) {
	case *message.PublishMessage:
		if msg.QoS() == message.QosAtMostOnce {
			//return fmt.Errorf("QoS 0 messages don't require ack")
			return errWaitMessage
		}

		return aq.insert(msg.PacketID(), msg, onComplete)

	case *message.SubscribeMessage:
		return aq.insert(msg.PacketID(), msg, onComplete)

	case *message.UnsubscribeMessage:
		return aq.insert(msg.PacketID(), msg, onComplete)

	case *message.PingreqMessage:
		aq.ping = AckMsg{
			Mtype:      message.PINGREQ,
			State:      message.RESERVED,
			Msgbuf:     make([]byte, 2),
			OnComplete: onComplete,
			timestamp:  time.Now().UnixNano(),
		}
		msg.Encode(aq.ping.Msgbuf)

	default:
		return errWaitMessage
	}

	return nil
}

// Ack takes the ack message supplied and updates the status of messages waiting.
func (aq *Ackqueue) Ack(msg message.Message) error {
	aq.mu.Lock()
	defer aq.mu.Unlock()

	switch msg.Type() {
	case message.PUBACK, message.PUBREC, message.PUBREL, message.PUBCOMP, message.SUBACK, message.UNSUBACK:
		// Check to see if the message w/ the same packet ID is in the queue
		i, ok := aq.emap[msg.PacketID()]
		if ok {
			// If message w/ the packet ID exists, update the message state and copy
			// the ack message
			aq.ring[i].State = msg.Type()

			ml := msg.Len()
			aq.ring[i].Ackbuf = make([]byte, ml)

			_, err := msg.Encode(aq.ring[i].Ackbuf)
			if err != nil {
				return err
			}
		}

	case message.PINGRESP:
		if aq.ping.Mtype == message.PINGREQ {
			aq.ping.State = message.PINGRESP
			aq.ping.Ackbuf = make([]byte, 2)
			msg.Encode(aq.ping.Ackbuf)
		}

	default:
		return errAckMessage
	}

	return nil
}

// Acked returns the list of messages that have completed the ack cycle.
//
// All occupied slots are scanned, not just the head of the queue. This
// prevents head-of-line blocking: a single delayed or lost ACK must not
// prevent all subsequently acknowledged messages from being processed.
func (aq *Ackqueue) Acked() []AckMsg {
	aq.mu.Lock()
	defer aq.mu.Unlock()

	aq.ackdone = aq.ackdone[0:0]

	if aq.ping.State == message.PINGRESP {
		aq.ackdone = append(aq.ackdone, aq.ping)
		aq.ping = AckMsg{}
	}

	// Scan all slots that were occupied when this call started. Removal
	// creates holes but does not shift other elements, so the iteration
	// range remains valid.
	n := aq.count
	for i := int64(0); i < n; i++ {
		idx := aq.index(aq.head + i)
		if aq.ring[idx].Mtype == 0 {
			// hole from a previous removal in this loop
			continue
		}
		switch aq.ring[idx].State {
		case message.PUBACK, message.PUBREL, message.PUBCOMP, message.SUBACK, message.UNSUBACK:
			aq.ackdone = append(aq.ackdone, aq.ring[idx])
			aq.removeAt(idx)
		}
	}

	// Advance head past any holes at the front of the queue.
	for aq.count > 0 && aq.ring[aq.head].Mtype == 0 {
		aq.head = aq.increment(aq.head)
	}

	return aq.ackdone
}

// TimedOut removes and returns all messages that have been waiting for their
// first ACK longer than maxAge (in nanoseconds). The ping slot is also
// checked. Only messages still in RESERVED state (no ACK received at all)
// are considered timed out.
func (aq *Ackqueue) TimedOut(maxAge int64) []AckMsg {
	aq.mu.Lock()
	defer aq.mu.Unlock()

	now := time.Now().UnixNano()
	var timedOut []AckMsg

	// Check the ping slot
	if aq.ping.Mtype == message.PINGREQ && aq.ping.State == message.RESERVED {
		if now-aq.ping.timestamp > maxAge {
			timedOut = append(timedOut, aq.ping)
			aq.ping = AckMsg{}
		}
	}

	// Scan all occupied slots for timed-out messages
	n := aq.count
	for i := int64(0); i < n; i++ {
		idx := aq.index(aq.head + i)
		if aq.ring[idx].Mtype == 0 {
			continue
		}
		if aq.ring[idx].State == message.RESERVED && now-aq.ring[idx].timestamp > maxAge {
			timedOut = append(timedOut, aq.ring[idx])
			aq.removeAt(idx)
		}
	}

	// Advance head past any holes at the front of the queue.
	for aq.count > 0 && aq.ring[aq.head].Mtype == 0 {
		aq.head = aq.increment(aq.head)
	}

	return timedOut
}

func (aq *Ackqueue) insert(pktid uint16, msg message.Message, onComplete interface{}) error {
	if aq.full() && len(aq.free) == 0 {
		aq.grow()
	}

	if _, ok := aq.emap[pktid]; !ok {
		// message length
		ml := msg.Len()

		// ackmsg
		am := AckMsg{
			Mtype:      msg.Type(),
			State:      message.RESERVED,
			Pktid:      msg.PacketID(),
			Msgbuf:     make([]byte, ml),
			OnComplete: onComplete,
			timestamp:  time.Now().UnixNano(),
		}

		if _, err := msg.Encode(am.Msgbuf); err != nil {
			return err
		}

		// Reuse a hole if available, otherwise append at tail.
		var idx int64
		if len(aq.free) > 0 {
			idx = aq.free[len(aq.free)-1]
			aq.free = aq.free[:len(aq.free)-1]
		} else {
			idx = aq.tail
			aq.tail = aq.increment(aq.tail)
		}

		aq.ring[idx] = am
		aq.emap[pktid] = idx
		aq.count++
	} else {
		// If packet w/ pktid already exist, then this must be a PUBLISH message
		// retransmission. Other message types should never send with the same
		// packet ID.
		pm, ok := msg.(*message.PublishMessage)
		if !ok {
			return fmt.Errorf("ack/insert: duplicate packet ID for %s message", msg.Name())
		}

		// A duplicate PUBLISH is only valid as a retransmission with the DUP
		// flag set. Without DUP this is a protocol violation.
		if !pm.Dup() {
			return fmt.Errorf("ack/insert: duplicate packet ID for PUBLISH message, but DUP flag is not set")
		}

		// Since it's a dup, there's really nothing we need to do. Moving on...
	}

	return nil
}

// removeAt removes the element at the given ring position, creating a hole
// that is tracked in the free list for reuse by insert().
func (aq *Ackqueue) removeAt(idx int64) {
	it := aq.ring[idx]
	// set this to empty ackmsg{} to ensure GC will collect the buffer
	aq.ring[idx] = AckMsg{}
	aq.count--
	delete(aq.emap, it.Pktid)
	aq.free = append(aq.free, idx)
}

func (aq *Ackqueue) grow() {
	if math.MaxInt64/2 < aq.size {
		panic("new size will overflow int64")
	}

	newsize := aq.size << 1
	newring := make([]AckMsg, newsize)
	newemap := make(map[uint16]int64, newsize)

	// Copy all occupied slots, compacting them so the new ring has no holes.
	ni := int64(0)
	for i := int64(0); i < aq.size; i++ {
		idx := aq.index(aq.head + i)
		if aq.ring[idx].Mtype != 0 {
			newring[ni] = aq.ring[idx]
			newemap[aq.ring[idx].Pktid] = ni
			ni++
		}
	}

	aq.size = newsize
	aq.mask = newsize - 1
	aq.ring = newring
	aq.emap = newemap
	aq.head = 0
	aq.tail = ni
	aq.free = aq.free[:0]
}

func (aq *Ackqueue) len() int {
	return int(aq.count)
}

func (aq *Ackqueue) cap() int {
	return int(aq.size)
}

func (aq *Ackqueue) index(n int64) int64 {
	return n & aq.mask
}

func (aq *Ackqueue) full() bool {
	return aq.count == aq.size
}

func (aq *Ackqueue) empty() bool {
	return aq.count == 0
}

func (aq *Ackqueue) increment(n int64) int64 {
	return aq.index(n + 1)
}

func powerOfTwo64(n int64) bool {
	return n != 0 && (n&(n-1)) == 0
}

func roundUpPowerOfTwo64(n int64) int64 {
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n |= n >> 32
	n++

	return n
}
