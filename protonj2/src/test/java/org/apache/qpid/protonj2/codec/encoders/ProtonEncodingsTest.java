/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.qpid.protonj2.codec.encoders;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;

import org.apache.qpid.protonj2.buffer.ProtonBuffer;
import org.apache.qpid.protonj2.buffer.ProtonBufferAllocator;
import org.apache.qpid.protonj2.codec.CodecTestSupport;
import org.apache.qpid.protonj2.codec.DecodeException;
import org.apache.qpid.protonj2.codec.EncodingCodes;
import org.apache.qpid.protonj2.types.Symbol;
import org.junit.jupiter.api.Test;

/**
 * Tests for the low level {@link ProtonEncodings} helper methods.
 */
class ProtonEncodingsTest extends CodecTestSupport {

    // Requires a UTF-16 surrogate pair, so occupies 2 chars but encodes to a single US-ASCII byte
    private static final String NON_BMP_CHAR = new String(Character.toChars(0x1F600));

    @Test
    public void testWriteSymbolFromAsciiString() {
        testWriteSymbolStringEncodingMatchesValue("Small String");
    }

    @Test
    public void testWriteSymbolFromAsciiStringOver255Bytes() {
        testWriteSymbolStringEncodingMatchesValue(repeat('a', 300));
    }

    @Test
    public void testWriteSymbolFromSurrogatePairStringSizeMatchesEncodedBytes() {
        testWriteSymbolStringEncodingMatchesValue("a" + NON_BMP_CHAR + "b");
    }

    @Test
    public void testWriteSymbolFromSurrogatePairStringOver255BytesSizeMatchesEncodedBytes() {
        testWriteSymbolStringEncodingMatchesValue(repeat(NON_BMP_CHAR, 150));
    }

    @Test
    public void testWriteSymbolFromMixedAsciiAndSurrogateStringSizeMatchesEncodedBytes() {
        testWriteSymbolStringEncodingMatchesValue("x-opt" + NON_BMP_CHAR + "-dest");
    }

    @Test
    public void testWriteSymbolFromNonAsciiStringDoesNotCorruptFollowingValues() {
        String first = "a" + NON_BMP_CHAR + "b";
        Symbol second = Symbol.valueOf("to");

        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        ProtonEncodings.writeSymbol(buffer, first);
        ProtonEncodings.writeSymbol(buffer, second);

        Symbol readFirst;
        Symbol readSecond;
        try {
            readFirst = decoder.readSymbol(buffer, decoderState);
            readSecond = decoder.readSymbol(buffer, decoderState);
        } catch (DecodeException ex) {
            throw new AssertionError("Values could not be read back in sequence, the first value claims "
                + "bytes belonging to the value that follows it: " + ex.getMessage(), ex);
        }

        assertEquals(expectedAsciiValue(first), readFirst, "First symbol value read from the encoding");
        assertEquals(second, readSecond, "Second symbol value read from the encoding");
        assertEquals(0, buffer.getReadableBytes(), "All encoded bytes consumed by the two values");
    }

    @Test
    public void testWriteSymbolFromSymbolWithAsciiValue() {
        testWriteSymbolEncodingMatchesValue(Symbol.valueOf("Small String"));
    }

    @Test
    public void testWriteSymbolFromSymbolWithSurrogatePairSizeMatchesEncodedBytes() {
        testWriteSymbolEncodingMatchesValue(Symbol.valueOf("a" + NON_BMP_CHAR + "b"));
    }

    @Test
    public void testWriteSymbolFromSymbolWithSurrogatePairsOver255BytesSizeMatchesEncodedBytes() {
        testWriteSymbolEncodingMatchesValue(Symbol.valueOf(repeat(NON_BMP_CHAR, 150)));
    }

    private void testWriteSymbolStringEncodingMatchesValue(String value) {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        ProtonEncodings.writeSymbol(buffer, value);

        byte[] expected = expectedSymbolEncoding(value.getBytes(StandardCharsets.US_ASCII));
        byte[] encoded = encodedBytes(buffer);

        assertArrayEquals(expected, encoded,
            "Symbol encoding of a String value must carry the encoded byte count in the size slot");

        // The encoding must stand on its own, with the value consuming exactly the bytes written for it.
        ProtonBuffer encodedCopy = copyOf(encoded);
        assertEquals(expectedAsciiValue(value), decoder.readSymbol(encodedCopy, decoderState),
            "Symbol value read back from the encoding");
        assertEquals(0, encodedCopy.getReadableBytes(), "Value consumed exactly the encoded bytes");
    }

    private void testWriteSymbolEncodingMatchesValue(Symbol value) {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        ProtonEncodings.writeSymbol(buffer, value);

        byte[] expected = expectedSymbolEncoding(value.toString().getBytes(StandardCharsets.US_ASCII));
        byte[] encoded = encodedBytes(buffer);

        assertArrayEquals(expected, encoded,
            "Symbol encoding of a Symbol value must carry the encoded byte count in the size slot");

        ProtonBuffer encodedCopy = copyOf(encoded);
        assertEquals(value, decoder.readSymbol(encodedCopy, decoderState), "Symbol value read back");
        assertEquals(0, encodedCopy.getReadableBytes(), "Value consumed exactly the encoded bytes");
    }

    // The compact form of the given symbol bytes: SYM8 when they fit in a byte, SYM32 when they don't.
    private static byte[] expectedSymbolEncoding(byte[] symbolBytes) {
        byte[] encoded;

        if (symbolBytes.length <= 255) {
            encoded = new byte[symbolBytes.length + 2];
            encoded[0] = EncodingCodes.SYM8;
            encoded[1] = (byte) symbolBytes.length;
            System.arraycopy(symbolBytes, 0, encoded, 2, symbolBytes.length);
        } else {
            int size = symbolBytes.length;
            encoded = new byte[symbolBytes.length + 5];
            encoded[0] = EncodingCodes.SYM32;
            encoded[1] = (byte) (size >>> 24);
            encoded[2] = (byte) (size >>> 16);
            encoded[3] = (byte) (size >>> 8);
            encoded[4] = (byte) size;
            System.arraycopy(symbolBytes, 0, encoded, 5, symbolBytes.length);
        }

        return encoded;
    }

    // US-ASCII replaces each unmappable character with '?', which is what a peer then receives.
    private static Symbol expectedAsciiValue(String value) {
        return Symbol.valueOf(new String(value.getBytes(StandardCharsets.US_ASCII), StandardCharsets.US_ASCII));
    }

    private static ProtonBuffer copyOf(byte[] bytes) {
        return ProtonBufferAllocator.defaultAllocator().allocate(bytes.length).writeBytes(bytes);
    }

    private static byte[] encodedBytes(ProtonBuffer buffer) {
        byte[] encoded = new byte[buffer.getReadableBytes()];
        buffer.copyInto(buffer.getReadOffset(), encoded, 0, encoded.length);
        return encoded;
    }

    private static String repeat(String value, int count) {
        StringBuilder builder = new StringBuilder(value.length() * count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }

    private static String repeat(char value, int count) {
        return repeat(String.valueOf(value), count);
    }
}
