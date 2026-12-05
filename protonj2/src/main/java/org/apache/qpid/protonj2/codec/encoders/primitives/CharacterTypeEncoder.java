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
package org.apache.qpid.protonj2.codec.encoders.primitives;

import org.apache.qpid.protonj2.buffer.ProtonBuffer;
import org.apache.qpid.protonj2.codec.EncoderState;
import org.apache.qpid.protonj2.codec.EncodingCodes;
import org.apache.qpid.protonj2.codec.encoders.AbstractPrimitiveTypeEncoder;

/**
 * Encoder of AMQP Character type values to a byte stream.
 */
public final class CharacterTypeEncoder extends AbstractPrimitiveTypeEncoder<Character> {

    public static final CharacterTypeEncoder INSTANCE = new CharacterTypeEncoder();

    @Override
    public Class<Character> getTypeClass() {
        return Character.class;
    }

    @Override
    public void writeType(ProtonBuffer buffer, EncoderState state, Character value) {
        checkValidCharValue(value.charValue());
        buffer.writeByte(EncodingCodes.CHAR);
        buffer.writeInt(value.charValue() & 0xffff);
    }

    @Override
    public void writeRawArray(ProtonBuffer buffer, EncoderState state, Object[] values) {
        for (Object charValue : values) {
            checkValidCharValue(((Character) charValue).charValue());
        }

        buffer.writeByte(EncodingCodes.CHAR);
        for (Object charValue : values) {
            buffer.writeInt(((Character) charValue).charValue() & 0xffff);
        }
    }

    public void writeRawArray(ProtonBuffer buffer, EncoderState state, char[] values) {
        for (char charValue : values) {
            checkValidCharValue(charValue);
        }

        buffer.writeByte(EncodingCodes.CHAR);
        for (char charValue : values) {
            buffer.writeInt(charValue & 0xffff);
        }
    }

    public void writeArray(ProtonBuffer buffer, EncoderState state, char[] values) {
        for (char charValue : values) {
            checkValidCharValue(charValue);
        }

        if (values.length < 64) {
            writeAsArray8(buffer, state, values);
        } else {
            writeAsArray32(buffer, state, values);
        }
    }

    private void writeAsArray8(ProtonBuffer buffer, EncoderState state, char[] values) {
        buffer.writeByte(EncodingCodes.ARRAY8);

        int startIndex = buffer.getWriteOffset();

        buffer.writeShort((short) values.length);

        // Write the array elements after writing the array length
        writeRawArray(buffer, state, values);

        // Move back and write the size
        int endIndex = buffer.getWriteOffset();
        long writeSize = endIndex - startIndex - Byte.BYTES;

        buffer.setByte(startIndex, (byte) writeSize);
    }

    private void writeAsArray32(ProtonBuffer buffer, EncoderState state, char[] values) {
        buffer.writeByte(EncodingCodes.ARRAY32);

        int startIndex = buffer.getWriteOffset();

        buffer.writeLong(values.length);

        // Write the array elements after writing the array length
        writeRawArray(buffer, state, values);

        // Move back and write the size
        int endIndex = buffer.getWriteOffset();
        long writeSize = endIndex - startIndex - Integer.BYTES;

        if (writeSize > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Cannot encode given array, encoded size to large: " + writeSize);
        }

        buffer.setInt(startIndex, (int) writeSize);
    }

    // AMQP char values are Unicode scalar values which excludes the surrogate code points
    // that Java uses to pair up into the code points of the supplementary character planes.
    private static void checkValidCharValue(char value) {
        if (Character.isSurrogate(value)) {
            throw new IllegalArgumentException(
                "Cannot encode Unicode surrogate char value as AMQP char type: U+" + Integer.toHexString(value & 0xFFFF));
        }
    }
}
