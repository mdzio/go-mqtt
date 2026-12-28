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
	"testing"

	"github.com/mdzio/go-mqtt/message"
	"github.com/stretchr/testify/require"
)

func TestAckQueueOutOfOrder(t *testing.T) {
	q := newAckqueue(5)
	require.Equal(t, 8, q.cap())

	// Packet IDs start at 1; SetPacketID(0) is a no-op.
	for i := 1; i <= 12; i++ {
		msg := newPublishMessage(uint16(i), 1)
		q.Wait(msg, nil)
	}

	require.Equal(t, 12, q.len())

	// ACK for packet ID 2 arrives before the one for packet ID 1 (out of
	// order). The acknowledged message must be processed immediately and
	// must not be blocked by the unacknowledged head of the queue.
	ack2 := message.NewPubackMessage()
	ack2.SetPacketID(2)
	q.Ack(ack2)

	acked := q.Acked()

	require.Equal(t, 1, len(acked))
	require.Equal(t, uint16(2), acked[0].Pktid)
	require.Equal(t, 11, q.len())

	ack1 := message.NewPubackMessage()
	ack1.SetPacketID(1)
	q.Ack(ack1)

	acked = q.Acked()

	require.Equal(t, 1, len(acked))
	require.Equal(t, uint16(1), acked[0].Pktid)
	require.Equal(t, 10, q.len())
}
