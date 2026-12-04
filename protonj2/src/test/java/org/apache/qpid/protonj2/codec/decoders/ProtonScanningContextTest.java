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
package org.apache.qpid.protonj2.codec.decoders;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.qpid.protonj2.buffer.ProtonBuffer;
import org.apache.qpid.protonj2.buffer.ProtonBufferAllocator;
import org.apache.qpid.protonj2.buffer.ProtonBufferInputStream;
import org.apache.qpid.protonj2.codec.CodecTestSupport;
import org.apache.qpid.protonj2.codec.DecodeEOFException;
import org.apache.qpid.protonj2.codec.DecodeException;
import org.apache.qpid.protonj2.codec.EncodingCodes;
import org.apache.qpid.protonj2.codec.StreamTypeDecoder;
import org.apache.qpid.protonj2.codec.TypeDecoder;
import org.apache.qpid.protonj2.codec.decoders.primitives.MapTypeDecoder;
import org.junit.jupiter.api.Test;

public class ProtonScanningContextTest extends CodecTestSupport {

    @Test
    public void testIsCompleteReturnsTrueWhenAllEntriesMatched() throws IOException {
        doTestIsCompleteReturnsTrueWhenAllEntriesMatched(false);
    }

    @Test
    public void testIsCompleteReturnsTrueWhenAllEntriesMatchedFromStream() throws IOException {
        doTestIsCompleteReturnsTrueWhenAllEntriesMatched(true);
    }

    private void doTestIsCompleteReturnsTrueWhenAllEntriesMatched(boolean fromStream) throws IOException {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        Map<String, Object> testMap = new LinkedHashMap<>();
        testMap.put("key-1", "1");
        testMap.put("key-2", "2");
        testMap.put("key-3", "3");

        encoder.writeObject(buffer, encoderState, testMap);

        // The context should report itself complete once the last sought entry has matched,
        // which happens inside the match callback as the entry is marked before the callback
        // is invoked, and should not report complete while entries are still being sought.
        final List<Boolean> completionAtMatch = new ArrayList<>();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-1", "key-2");

        if (fromStream) {
            final InputStream stream = new ProtonBufferInputStream(buffer);
            final MapTypeDecoder typeDecoder = (MapTypeDecoder) streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
            typeDecoder.scanKeys(stream, streamDecoderState, context, (k, v) -> completionAtMatch.add(context.isComplete()));
        } else {
            final MapTypeDecoder typeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(buffer, decoderState);
            typeDecoder.scanKeys(buffer, decoderState, context, (k, v) -> completionAtMatch.add(context.isComplete()));
        }

        assertEquals(Arrays.asList(false, true), completionAtMatch);
    }

    @Test
    public void testResetClearsCompletionStateAndAllowsReuse() throws IOException {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        Map<String, Object> testMap = new LinkedHashMap<>();
        testMap.put("key-1", "1");

        encoder.writeObject(buffer, encoderState, testMap);

        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-1");
        final List<Boolean> completionAtMatch = new ArrayList<>();

        ProtonBuffer scan1 = buffer.copy();
        final MapTypeDecoder typeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(scan1, decoderState);
        typeDecoder.scanKeys(scan1, decoderState, context, (k, v) -> completionAtMatch.add(context.isComplete()));

        assertEquals(Arrays.asList(true), completionAtMatch);
        assertFalse(context.isComplete());

        // Context is auto-reset by the scan, explicit reset of the completed state must
        // also allow the same context to be used to scan a second encoded value.
        context.reset();
        assertFalse(context.isComplete());

        ProtonBuffer scan2 = buffer.copy();
        final MapTypeDecoder secondTypeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(scan2, decoderState);
        secondTypeDecoder.scanKeys(scan2, decoderState, context, (k, v) -> completionAtMatch.add(context.isComplete()));

        assertEquals(Arrays.asList(true, true), completionAtMatch);
    }

    @Test
    public void testMatchesDoesNotMatchShorterCandidateThatIsPrefixOfEntry() throws IOException {
        // The encoded candidate "key-2" is shorter than the sought entry "key-22" and is
        // a prefix of it, it must not be reported as a match of the sought entry.
        ProtonBuffer candidate = encodedString("key-2");
        TypeDecoder<?> stringDecoder = decoder.readNextTypeDecoder(candidate, decoderState);
        int encodedSize = stringDecoder.readSize(candidate, decoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-22");

        assertFalse(context.matches(stringDecoder, candidate, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testMatchesDoesNotMatchZeroLengthCandidate() throws IOException {
        // A zero length encoded candidate such as an empty String key cannot match a
        // non-empty sought entry just because there are no bytes left to compare.
        ProtonBuffer candidate = encodedString("");
        TypeDecoder<?> stringDecoder = decoder.readNextTypeDecoder(candidate, decoderState);
        int encodedSize = stringDecoder.readSize(candidate, decoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2");

        assertFalse(context.matches(stringDecoder, candidate, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testStreamMatchesDoesNotMatchShorterCandidateThatIsPrefixOfEntry() throws IOException {
        ProtonBuffer candidate = encodedString("key-2");
        InputStream stream = new ProtonBufferInputStream(candidate);
        StreamTypeDecoder<?> stringDecoder = streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
        int encodedSize = stringDecoder.readSize(stream, streamDecoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-22");

        assertFalse(context.matches(stringDecoder, stream, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testStreamMatchesDoesNotMatchZeroLengthCandidate() throws IOException {
        ProtonBuffer candidate = encodedString("");
        InputStream stream = new ProtonBufferInputStream(candidate);
        StreamTypeDecoder<?> stringDecoder = streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
        int encodedSize = stringDecoder.readSize(stream, streamDecoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2");

        assertFalse(context.matches(stringDecoder, stream, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testMatchesIgnoresCandidateOfDifferentKeyType() throws IOException {
        // A Symbol key with the same encoded bytes as a String entry in the search
        // domain must not be matched because the context expects String keys.
        ProtonBuffer candidate = encodedSymbol("key-2");
        TypeDecoder<?> symbolDecoder = decoder.readNextTypeDecoder(candidate, decoderState);
        int encodedSize = symbolDecoder.readSize(candidate, decoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2");

        assertFalse(context.matches(symbolDecoder, candidate, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testMatchesWithNullConsumerStillReportsMatch() throws IOException {
        ProtonBuffer candidate = encodedString("key-2");
        TypeDecoder<?> stringDecoder = decoder.readNextTypeDecoder(candidate, decoderState);
        int encodedSize = stringDecoder.readSize(candidate, decoderState);

        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2");

        // The match consumer is documented as optional, a match must still be
        // reported and the context advanced when no consumer is given.
        assertTrue(context.matches(stringDecoder, candidate, encodedSize, null));
        assertTrue(context.isComplete());
    }

    @Test
    public void testStreamMatchesWithNullConsumerStillReportsMatch() throws IOException {
        ProtonBuffer candidate = encodedString("key-2");
        InputStream stream = new ProtonBufferInputStream(candidate);
        StreamTypeDecoder<?> stringDecoder = streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
        int encodedSize = stringDecoder.readSize(stream, streamDecoderState);

        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2");

        assertTrue(context.matches(stringDecoder, stream, encodedSize, null));
        assertTrue(context.isComplete());
    }

    @Test
    public void testEmptyDomainContextIsVacuouslyComplete() throws IOException {
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext();

        assertTrue(context.isComplete());

        context.reset();
        assertTrue(context.isComplete());

        // A vacuously complete context must never report a match for any candidate.
        ProtonBuffer candidate = encodedString("key-2");
        TypeDecoder<?> stringDecoder = decoder.readNextTypeDecoder(candidate, decoderState);
        int encodedSize = stringDecoder.readSize(candidate, decoderState);

        final AtomicBoolean matchFound = new AtomicBoolean();
        assertFalse(context.matches(stringDecoder, candidate, encodedSize, (k) -> matchFound.set(true)));
        assertFalse(matchFound.get());
    }

    @Test
    public void testDuplicateDomainEntriesCompleteOnlyAfterEveryOccurrenceMatches() throws IOException {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        // Map encoding with the same key occurring twice, one sought entry can match
        // only one key occurrence so a duplicated search entry is not complete until
        // a matching occurrence is seen for each duplicate in the search domain.
        buffer.writeByte(EncodingCodes.MAP8);
        buffer.writeByte((byte) 23);  // count byte + two 11 byte key/value pairs
        buffer.writeByte((byte) 4);
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 5);
        buffer.writeBytes("key-2".getBytes(StandardCharsets.UTF_8));
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 2);
        buffer.writeBytes("v1".getBytes(StandardCharsets.UTF_8));
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 5);
        buffer.writeBytes("key-2".getBytes(StandardCharsets.UTF_8));
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 2);
        buffer.writeBytes("v2".getBytes(StandardCharsets.UTF_8));

        final List<Boolean> completionAtMatch = new ArrayList<>();
        final List<Object> valuesAtMatch = new ArrayList<>();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("key-2", "key-2");

        final MapTypeDecoder typeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(buffer, decoderState);
        typeDecoder.scanKeys(buffer, decoderState, context, (k, v) -> {
            completionAtMatch.add(context.isComplete());
            valuesAtMatch.add(v);
        });

        assertEquals(2, completionAtMatch.size());
        assertEquals(Arrays.asList(false, true), completionAtMatch);
        assertEquals(Arrays.asList((Object) "v1", "v2"), valuesAtMatch);
    }

    @Test
    public void testConstructorRejectsNullExpectedType() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(null, "key-1", rawBytes("key-1")));
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(null, Arrays.asList("key-1"), Arrays.asList(rawBytes("key-1"))));
    }

    @Test
    public void testConstructorRejectsNullEntriesList() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(String.class, (List<String>) null, Arrays.asList(rawBytes("key-1"))));
    }

    @Test
    public void testConstructorRejectsNullEncodedEntriesList() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(String.class, Arrays.asList("key-1"), (List<ProtonBuffer>) null));
    }

    @Test
    public void testConstructorRejectsNullEntryElement() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(String.class, Arrays.asList("key-1", null),
                Arrays.asList(rawBytes("key-1"), rawBytes("key-2"))));
    }

    @Test
    public void testConstructorRejectsNullEncodedEntryElement() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(String.class, Arrays.asList("key-1", "key-2"),
                Arrays.asList(rawBytes("key-1"), null)));
    }

    @Test
    public void testConstructorRejectsNullEncodedEntryForSingleEntry() {
        assertThrows(NullPointerException.class,
            () -> new ProtonScanningContext<String>(String.class, "key-1", (ProtonBuffer) null));
    }

    @Test
    public void testConstructorRejectsMismatchedEntryAndEncodedEntryListSizes() {
        assertThrows(IllegalArgumentException.class,
            () -> new ProtonScanningContext<String>(String.class, Arrays.asList("key-1", "key-2"),
                Arrays.asList(rawBytes("key-1"))));
        assertThrows(IllegalArgumentException.class,
            () -> new ProtonScanningContext<String>(String.class, Arrays.asList("key-1"),
                Arrays.asList(rawBytes("key-1"), rawBytes("key-2"))));
    }

    @Test
    public void testConstructorDefendsAgainstCallerListMutation() throws IOException {
        ProtonBuffer testMap = ProtonBufferAllocator.defaultAllocator().allocate();
        Map<String, Object> propertiesMap = new LinkedHashMap<>();
        propertiesMap.put("key-1", "1");
        encoder.writeObject(testMap, encoderState, propertiesMap);

        final List<String> entries = new ArrayList<>();
        entries.add("key-1");
        final List<ProtonBuffer> encodedEntries = new ArrayList<>();
        encodedEntries.add(rawBytes("key-1"));

        final ProtonScanningContext<String> context = new ProtonScanningContext<String>(String.class, entries, encodedEntries);

        // The caller is free to reuse or clear the lists it supplied after construction,
        // the context must keep scanning with the entries it was created with.
        entries.clear();
        encodedEntries.clear();

        final List<Object> matchedKeys = new ArrayList<>();
        ProtonBuffer scan = testMap.copy();
        final MapTypeDecoder typeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(scan, decoderState);
        typeDecoder.scanKeys(scan, decoderState, context, (k, v) -> matchedKeys.add(k));

        assertEquals(Arrays.asList("key-1"), matchedKeys);
    }

    @Test
    public void testConstructorEntriesRetainOriginalValuesAfterCallerListEdit() throws IOException {
        ProtonBuffer testMap = ProtonBufferAllocator.defaultAllocator().allocate();
        Map<String, Object> propertiesMap = new LinkedHashMap<>();
        propertiesMap.put("key-1", "1");
        encoder.writeObject(testMap, encoderState, propertiesMap);

        final List<String> entries = new ArrayList<>();
        entries.add("key-1");
        final List<ProtonBuffer> encodedEntries = new ArrayList<>();
        encodedEntries.add(rawBytes("key-1"));

        final ProtonScanningContext<String> context = new ProtonScanningContext<String>(String.class, entries, encodedEntries);

        // Editing a supplied entry must not change the value reported by a later match.
        entries.set(0, "edited-key");

        final List<Object> matchedKeys = new ArrayList<>();
        ProtonBuffer scan = testMap.copy();
        final MapTypeDecoder typeDecoder = (MapTypeDecoder) decoder.readNextTypeDecoder(scan, decoderState);
        typeDecoder.scanKeys(scan, decoderState, context, (k, v) -> matchedKeys.add(k));

        assertEquals(Arrays.asList("key-1"), matchedKeys);
    }

    @Test
    public void testContextResetAfterFailedScanAllowsReuse() throws IOException {
        doTestContextResetAfterFailedScanAllowsReuse(false);
    }

    @Test
    public void testContextResetAfterFailedScanAllowsReuseFromStream() throws IOException {
        doTestContextResetAfterFailedScanAllowsReuse(true);
    }

    private void doTestContextResetAfterFailedScanAllowsReuse(boolean fromStream) throws IOException {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();

        // Malformed map whose first key entry claims a body size extending past the
        // encoded map, completed using bytes of the value that follows the map. The
        // sought key matches from the overrun bytes and the scan then fails because
        // the encoded entries exceeded the encoded size of the map.
        buffer.writeByte(EncodingCodes.MAP8);
        buffer.writeByte((byte) 5);  // Size: count byte plus the 4 following entry bytes
        buffer.writeByte((byte) 4);  // Count: 2 key/value pairs
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 6);  // Key claims a 6 byte body, only 2 map bytes remain
        buffer.writeByte((byte) 'B');
        buffer.writeByte((byte) 'B');

        // End of the encoded map, the following bytes belong to another encoded value.
        buffer.writeBytes("BBBB".getBytes(StandardCharsets.US_ASCII));
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) 1);
        buffer.writeByte((byte) 'x');
        buffer.writeByte(EncodingCodes.BOOLEAN_TRUE);

        // Two sought entries so the first match does not complete the context and the
        // scan runs on into the malformed encodings and fails with partial state.
        final List<String> failedScanMatches = new ArrayList<>();
        final ProtonScanningContext<String> context = ProtonScanningContext.createStringScanContext("BBBBBB", "key-2");

        if (fromStream) {
            final InputStream stream = new ProtonBufferInputStream(buffer);
            final MapTypeDecoder result = (MapTypeDecoder) streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
            assertNotNull(result);
            try {
                result.scanKeys(stream, streamDecoderState, context, (k, v) -> failedScanMatches.add(k));
                fail("Should have thrown as the encoded entries exceeded the map indicated size.");
            } catch (DecodeException | DecodeEOFException ex) {
                // Expected, the malformed encodings read beyond the encoded map size
            }
        } else {
            final MapTypeDecoder result = (MapTypeDecoder) decoder.readNextTypeDecoder(buffer, decoderState);
            assertNotNull(result);
            try {
                result.scanKeys(buffer, decoderState, context, (k, v) -> failedScanMatches.add(k));
                fail("Should have thrown as the encoded entries exceeded the map indicated size.");
            } catch (DecodeException | DecodeEOFException ex) {
                // Expected, the scan read past the encoded size indicated by the map
            }
        }

        assertEquals(Arrays.asList("BBBBBB"), failedScanMatches);

        // The failed scan must leave the context reset despite the partial matches,
        // otherwise the rescan below would skip the already matched entry.
        assertFalse(context.isComplete());

        ProtonBuffer rescanBuffer = ProtonBufferAllocator.defaultAllocator().allocate();
        Map<String, Object> testMap = new LinkedHashMap<>();
        testMap.put("key-2", "2");
        testMap.put("BBBBBB", "big-value");
        encoder.writeObject(rescanBuffer, encoderState, testMap);

        final List<String> rescanMatches = new ArrayList<>();
        final List<Boolean> completeAtMatch = new ArrayList<>();
        if (fromStream) {
            final InputStream stream = new ProtonBufferInputStream(rescanBuffer);
            final MapTypeDecoder result = (MapTypeDecoder) streamDecoder.readNextTypeDecoder(stream, streamDecoderState);
            assertNotNull(result);
            result.scanKeys(stream, streamDecoderState, context, (k, v) -> {
                rescanMatches.add(k);
                completeAtMatch.add(context.isComplete());
            });
            assertEquals(0, stream.available());
        } else {
            final MapTypeDecoder result = (MapTypeDecoder) decoder.readNextTypeDecoder(rescanBuffer, decoderState);
            assertNotNull(result);
            result.scanKeys(rescanBuffer, decoderState, context, (k, v) -> {
                rescanMatches.add(k);
                completeAtMatch.add(context.isComplete());
            });
            assertFalse(rescanBuffer.isReadable());
        }

        assertEquals(Arrays.asList("key-2", "BBBBBB"), rescanMatches);
        assertEquals(Arrays.asList(false, true), completeAtMatch);
    }

    private static ProtonBuffer rawBytes(String value) {
        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();
        buffer.writeBytes(value.getBytes(StandardCharsets.UTF_8));
        return buffer;
    }

    private static ProtonBuffer encodedString(String value) {
        final byte[] encoded = value.getBytes(StandardCharsets.UTF_8);

        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();
        buffer.writeByte(EncodingCodes.STR8);
        buffer.writeByte((byte) encoded.length);
        buffer.writeBytes(encoded);

        return buffer;
    }

    private static ProtonBuffer encodedSymbol(String value) {
        final byte[] encoded = value.getBytes(StandardCharsets.US_ASCII);

        ProtonBuffer buffer = ProtonBufferAllocator.defaultAllocator().allocate();
        buffer.writeByte(EncodingCodes.SYM8);
        buffer.writeByte((byte) encoded.length);
        buffer.writeBytes(encoded);

        return buffer;
    }
}
