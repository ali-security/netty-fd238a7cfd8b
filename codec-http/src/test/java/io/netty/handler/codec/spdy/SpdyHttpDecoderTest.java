/*
 * Copyright 2020 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.spdy;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.TooLongFrameException;
import io.netty.handler.codec.http.FullHttpMessage;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static io.netty.handler.codec.spdy.SpdyHeaders.HttpNames.HOST;
import static io.netty.handler.codec.spdy.SpdyHeaders.HttpNames.METHOD;
import static io.netty.handler.codec.spdy.SpdyHeaders.HttpNames.PATH;
import static io.netty.handler.codec.spdy.SpdyHeaders.HttpNames.SCHEME;
import static io.netty.handler.codec.spdy.SpdyHeaders.HttpNames.VERSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SpdyHttpDecoderTest {

    private static final int STREAM_ID = 1;

    private final Map<Integer, FullHttpMessage> messageMap = new HashMap<Integer, FullHttpMessage>();

    private SpdyHttpDecoder newDecoder(int maxContentLength) {
        return new SpdyHttpDecoder(SpdyVersion.SPDY_3_1, maxContentLength, messageMap, true);
    }

    private static SpdySynStreamFrame newSynStreamFrame() {
        SpdySynStreamFrame frame = new DefaultSpdySynStreamFrame(STREAM_ID, 0, (byte) 0);
        frame.headers().set(METHOD, "POST");
        frame.headers().set(PATH, "/");
        frame.headers().set(VERSION, "HTTP/1.1");
        frame.headers().set(HOST, "localhost");
        frame.headers().set(SCHEME, "https");
        frame.setLast(false);
        return frame;
    }

    @Test
    public void testDuplicateSynStreamReleasesPreviousMessage() {
        EmbeddedChannel ch = new EmbeddedChannel(newDecoder(1024));
        assertFalse(ch.writeInbound(newSynStreamFrame()));
        FullHttpMessage first = messageMap.get(STREAM_ID);
        assertNotNull(first);
        assertEquals(1, first.refCnt());

        assertFalse(ch.writeInbound(newSynStreamFrame()));
        assertEquals(0, first.refCnt());

        FullHttpMessage second = messageMap.get(STREAM_ID);
        assertNotNull(second);
        assertEquals(1, second.refCnt());

        assertFalse(ch.finishAndReleaseAll());
        assertEquals(0, second.refCnt());
    }

    @Test
    public void testRstStreamReleasesPendingMessage() {
        EmbeddedChannel ch = new EmbeddedChannel(newDecoder(1024));
        assertFalse(ch.writeInbound(newSynStreamFrame()));
        FullHttpMessage pending = messageMap.get(STREAM_ID);
        assertNotNull(pending);

        assertFalse(ch.writeInbound(new DefaultSpdyRstStreamFrame(STREAM_ID, SpdyStreamStatus.CANCEL)));
        assertEquals(0, pending.refCnt());
        assertTrue(messageMap.isEmpty());

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testHandlerRemovedReleasesPendingMessages() {
        SpdyHttpDecoder decoder = newDecoder(1024);
        EmbeddedChannel ch = new EmbeddedChannel(decoder);
        assertFalse(ch.writeInbound(newSynStreamFrame()));
        FullHttpMessage pending = messageMap.get(STREAM_ID);
        assertNotNull(pending);

        ch.pipeline().remove(decoder);
        assertEquals(0, pending.refCnt());
        assertTrue(messageMap.isEmpty());

        assertFalse(ch.finishAndReleaseAll());
    }

    @Test
    public void testChannelInactiveReleasesPendingMessages() {
        EmbeddedChannel ch = new EmbeddedChannel(newDecoder(1024));
        assertFalse(ch.writeInbound(newSynStreamFrame()));
        FullHttpMessage pending = messageMap.get(STREAM_ID);
        assertNotNull(pending);

        assertFalse(ch.finishAndReleaseAll());
        assertEquals(0, pending.refCnt());
        assertTrue(messageMap.isEmpty());
    }

    @Test
    public void testContentLengthExceededReleasesPendingMessage() {
        EmbeddedChannel ch = new EmbeddedChannel(newDecoder(4));
        assertFalse(ch.writeInbound(newSynStreamFrame()));
        FullHttpMessage pending = messageMap.get(STREAM_ID);
        assertNotNull(pending);

        try {
            ch.writeInbound(new DefaultSpdyDataFrame(STREAM_ID, Unpooled.wrappedBuffer(new byte[8])));
            fail();
        } catch (TooLongFrameException expected) {
            // expected
        }
        assertEquals(0, pending.refCnt());
        assertTrue(messageMap.isEmpty());

        assertFalse(ch.finishAndReleaseAll());
    }
}
