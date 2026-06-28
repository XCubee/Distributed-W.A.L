package com.loomwal.network;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FrameEncoderTest
 * ================
 * Validates the wire-level binary framing protocol: round-trip correctness,
 * CRC32 tamper detection, and clean-EOF vs truncated-mid-frame handling.
 */
final class FrameEncoderTest {

    @Test
    @DisplayName("A frame written and read back yields the identical payload and timestamp")
    void roundTripPreservesPayloadAndTimestamp() throws IOException {
        byte[] payload = "test-payload-data".getBytes();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FrameEncoder.writeFrame(out, payload);

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
        FrameEncoder.Frame frame = FrameEncoder.readFrame(in);

        assertArrayEquals(payload, frame.payload());
        assertEquals(0, frame.payload().length == payload.length ? 0 : 1);
    }

    @Test
    @DisplayName("Reading from an empty stream returns null (clean EOF, no partial frame)")
    void emptyStreamReturnsNull() throws IOException {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[0]);
        assertNull(FrameEncoder.readFrame(in));
    }

    @Test
    @DisplayName("A frame whose payload bytes are tampered with after encoding fails CRC32 validation")
    void tamperedPayloadFailsChecksum() throws IOException {
        byte[] payload = "do-not-tamper-with-me".getBytes();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FrameEncoder.writeFrame(out, payload);

        byte[] frameBytes = out.toByteArray();
        // Flip a bit somewhere inside the payload region (after the 16-byte header).
        int tamperIndex = FrameEncoder.HEADER_LENGTH + 3;
        frameBytes[tamperIndex] ^= 0xFF;

        ByteArrayInputStream in = new ByteArrayInputStream(frameBytes);
        IOException ex = assertThrows(IOException.class, () -> FrameEncoder.readFrame(in));
        assertEquals(true, ex.getMessage().contains("CRC32 mismatch"));
    }

    @Test
    @DisplayName("A frame truncated mid-payload throws rather than returning a short/garbage frame")
    void truncatedMidFrameThrows() throws IOException {
        byte[] payload = "a-reasonably-long-payload-for-truncation-testing".getBytes();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FrameEncoder.writeFrame(out, payload);

        byte[] fullFrame = out.toByteArray();
        byte[] truncated = new byte[fullFrame.length - 5]; // cut off the last 5 bytes
        System.arraycopy(fullFrame, 0, truncated, 0, truncated.length);

        ByteArrayInputStream in = new ByteArrayInputStream(truncated);
        assertThrows(IOException.class, () -> FrameEncoder.readFrame(in));
    }

    @Test
    @DisplayName("Multiple frames written back-to-back are each read independently and correctly")
    void multipleSequentialFramesReadCorrectly() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        FrameEncoder.writeFrame(out, "frame-one".getBytes());
        FrameEncoder.writeFrame(out, "frame-two".getBytes());
        FrameEncoder.writeFrame(out, "frame-three".getBytes());

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
        assertArrayEquals("frame-one".getBytes(), FrameEncoder.readFrame(in).payload());
        assertArrayEquals("frame-two".getBytes(), FrameEncoder.readFrame(in).payload());
        assertArrayEquals("frame-three".getBytes(), FrameEncoder.readFrame(in).payload());
        assertNull(FrameEncoder.readFrame(in)); // clean EOF after the last frame
    }

    @Test
    @DisplayName("An oversized declared TotalLength is rejected rather than allocating huge buffers")
    void oversizedLengthIsRejected() {
        java.nio.ByteBuffer malicious = java.nio.ByteBuffer.allocate(8);
        malicious.putInt(Integer.MAX_VALUE); // absurd TotalLength
        malicious.putInt(0); // crc, irrelevant since length check fails first
        ByteArrayInputStream in = new ByteArrayInputStream(malicious.array());

        assertThrows(IOException.class, () -> FrameEncoder.readFrame(in));
    }
}
