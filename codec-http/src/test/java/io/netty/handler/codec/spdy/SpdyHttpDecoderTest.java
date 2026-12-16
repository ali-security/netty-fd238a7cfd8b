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

    /**
     * A non-final SYN_STREAM buffers a request while its body/trailers arrive later. Prior to the
     * fix, an attacker could keep the stream open and send an unbounded number of non-final HEADERS
     * frames, each appended verbatim to the buffered message with no cumulative cap, exhausting the
     * heap. The decoder must bound the total accumulated header size, mirroring the cap HTTP/2 places
     * on its decoded header list (see HpackDecoder/Http2CodecUtil#headerListSizeExceeded).
     */
    @Test
    public void testUnboundedHeaderAccumulationIsRejected() {
        int maxHeadersSize = 8192;
        int maxContentLength = 8192;
        Map<Integer, FullHttpMessage> messageMap = new HashMap<Integer, FullHttpMessage>();
        final EmbeddedChannel ch = new EmbeddedChannel(
            new SpdyHttpDecoder(SpdyVersion.SPDY_3_1, maxHeadersSize, maxContentLength, messageMap, true));

        SpdySynStreamFrame synStream = new DefaultSpdySynStreamFrame(1, 0, (byte) 0);
        synStream.setLast(false);
        synStream.headers().set(":method", "GET");
        synStream.headers().set(":path", "/");
        synStream.headers().set(":version", "HTTP/1.1");
        synStream.headers().set(":scheme", "https");
        synStream.headers().set(":host", "netty.io");
        assertFalse(ch.writeInbound(synStream));

        assertTrue(messageMap.containsKey(1));

        try {
            try {
                for (int frame = 0; frame < 1000; frame++) {
                    SpdyHeadersFrame headers = new DefaultSpdyHeadersFrame(1);
                    headers.setLast(false);
                    for (int i = 0; i < 100; i++) {
                        headers.headers().add("x-pad-" + frame + '-' + i, "v");
                    }
                    ch.writeInbound(headers);
                }
                fail("TooLongFrameException expected");
            } catch (TooLongFrameException expected) {
                // expected
            }

            // The buffered message must be removed and released once the cumulative header
            // size guard trips, instead of being retained for the lifetime of the connection.
            assertFalse(messageMap.containsKey(1));
        } finally {
            ch.finishAndReleaseAll();
        }
    }

    @Test
    public void testHeadersWithinLimitAreAccepted() {
        int maxHeadersSize = 8192;
        int maxContentLength = 8192;
        EmbeddedChannel ch = new EmbeddedChannel(
                new SpdyHttpDecoder(SpdyVersion.SPDY_3_1, maxHeadersSize,
                    maxContentLength, new HashMap<Integer, FullHttpMessage>(), true));

        SpdySynStreamFrame synStream = new DefaultSpdySynStreamFrame(1, 0, (byte) 0);
        synStream.setLast(false);
        synStream.headers().set(":method", "GET");
        synStream.headers().set(":path", "/");
        synStream.headers().set(":version", "HTTP/1.1");
        synStream.headers().set(":scheme", "https");
        synStream.headers().set(":host", "netty.io");
        assertFalse(ch.writeInbound(synStream));

        SpdyHeadersFrame headers = new DefaultSpdyHeadersFrame(1);
        headers.setLast(true);
        headers.headers().add("x-small", "value");
        assertTrue(ch.writeInbound(headers));

        Object decoded = ch.readInbound();
        assertTrue(decoded instanceof FullHttpMessage);
        ((FullHttpMessage) decoded).release();

        ch.finishAndReleaseAll();
    }
}
