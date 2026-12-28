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

func TestSessionInit(t *testing.T) {
	sess := &Session{}
	cmsg := newConnectMessage()

	err := sess.Init(cmsg)
	require.NoError(t, err)
	require.Equal(t, len(sess.cbuf), cmsg.Len())
	require.Equal(t, cmsg.WillQos(), sess.Cmsg.WillQos())
	require.Equal(t, cmsg.Version(), sess.Cmsg.Version())
	require.Equal(t, cmsg.CleanSession(), sess.Cmsg.CleanSession())
	require.Equal(t, cmsg.ClientID(), sess.Cmsg.ClientID())
	require.Equal(t, cmsg.KeepAlive(), sess.Cmsg.KeepAlive())
	require.Equal(t, cmsg.WillTopic(), sess.Cmsg.WillTopic())
	require.Equal(t, cmsg.WillMessage(), sess.Cmsg.WillMessage())
	require.Equal(t, cmsg.Username(), sess.Cmsg.Username())
	require.Equal(t, cmsg.Password(), sess.Cmsg.Password())
	require.Equal(t, []byte("will"), sess.Will.Topic())
	require.Equal(t, cmsg.WillQos(), sess.Will.QoS())

	sess.AddTopic("test", 1)
	require.Equal(t, 1, len(sess.topics))

	topics, qoss, err := sess.Topics()
	require.NoError(t, err)
	require.Equal(t, 1, len(topics))
	require.Equal(t, 1, len(qoss))
	require.Equal(t, "test", topics[0])
	require.Equal(t, 1, int(qoss[0]))

	sess.RemoveTopic("test")
	require.Equal(t, 0, len(sess.topics))
}

func TestSessionPublishAckqueue(t *testing.T) {
	sess := &Session{}
	cmsg := newConnectMessage()
	err := sess.Init(cmsg)
	require.NoError(t, err)

	// Packet IDs start at 1; SetPacketID(0) is a no-op.
	for i := 1; i <= 12; i++ {
		msg := newPublishMessage(uint16(i), 1)
		sess.Pub1ack.Wait(msg, nil)
	}

	require.Equal(t, 12, sess.Pub1ack.len())

	// ACK for packet ID 2 arrives out of order (before packet ID 1).
	// It must be processed immediately, not blocked by the queue head.
	ack2 := message.NewPubackMessage()
	ack2.SetPacketID(2)
	sess.Pub1ack.Ack(ack2)

	acked := sess.Pub1ack.Acked()
	require.Equal(t, 1, len(acked))
	require.Equal(t, uint16(2), acked[0].Pktid)

	ack1 := message.NewPubackMessage()
	ack1.SetPacketID(1)
	sess.Pub1ack.Ack(ack1)

	acked = sess.Pub1ack.Acked()
	require.Equal(t, 1, len(acked))
	require.Equal(t, uint16(1), acked[0].Pktid)
}

func newConnectMessage() *message.ConnectMessage {
	msg := message.NewConnectMessage()
	msg.SetWillQos(1)
	msg.SetVersion(4)
	msg.SetCleanSession(true)
	msg.SetClientID([]byte("surgemq"))
	msg.SetKeepAlive(10)
	msg.SetWillTopic([]byte("will"))
	msg.SetWillMessage([]byte("send me home"))
	msg.SetUsername([]byte("surgemq"))
	msg.SetPassword([]byte("verysecret"))

	return msg
}

func newPublishMessage(pktid uint16, qos byte) *message.PublishMessage {
	msg := message.NewPublishMessage()
	msg.SetPacketID(pktid)
	msg.SetTopic([]byte("abc"))
	msg.SetPayload([]byte("abc"))
	msg.SetQoS(qos)

	return msg
}
