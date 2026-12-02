import Config from '@cocreate/config';
import { createSegments, createSegmentManifest, SegmentAssembler } from '@cocreate/utils/segments';

function getMeshSegmentSize() {
    const kib = Number(Config.get('socket.chunkSize') ?? 64);
    if (!Number.isInteger(kib) || kib < 16 || kib > 1024) {
        throw new RangeError('socket.chunkSize must be an integer from 16 to 1024 KiB');
    }
    return kib * 1024;
}

async function sendMessage(socket, data, segmentSize) {
    while ((socket.bufferedAmount || 0) > Math.max(segmentSize * 2, 128 * 1024))
        await new Promise(resolve => setTimeout(resolve, 10));
    await new Promise((resolve, reject) => {
        try {
            if (socket.send.length >= 3) socket.send(data, {}, error => error ? reject(error) : resolve());
            else if (socket.send.length === 2) socket.send(data, error => error ? reject(error) : resolve());
            else { socket.send(data); resolve(); }
        } catch (error) { reject(error); }
    });
}

/** Send a CoSON envelope and its binary sections over a Cluster-owned WebSocket. */
export async function sendMeshSegments(socket, segments) {
    const segmentSize = getMeshSegmentSize();
    const manifest = createSegmentManifest(segments.binaries);
    const { messageId } = manifest;
    const binaryIds = manifest.segmentIds;
    const index = segments.index ? new TextDecoder().decode(segments.index) : null;
    const envelope = JSON.stringify({
        $cosonSegments: 1,
        messageId,
        flags: segments.flags,
        index,
        binaryIds,
        value: JSON.parse(segments.json)
    });
    await sendMessage(socket, envelope, segmentSize);
    let sent = envelope.length;
    for (let i = 0; i < segments.binaries.length; i++) {
        for (const segment of createSegments(segments.binaries[i], segmentSize, { id: binaryIds[i] })) {
            await sendMessage(socket, segment, segmentSize);
            sent += segment.byteLength;
        }
    }
    return sent;
}

/** Receive Cluster WebSocket messages through Utils' transport-independent assembler. */
export function receiveMeshSegment(state, data, isBinary) {
    state.segmentAssembler ||= new SegmentAssembler();
    if (isBinary) {
        const complete = state.segmentAssembler.push(data);
        return complete?.legacy ? complete : toCoSONSegments(complete);
    }
    const envelope = JSON.parse(typeof data === 'string' ? data : new TextDecoder().decode(data));
    if (!envelope || envelope.$cosonSegments !== 1 || !Array.isArray(envelope.binaryIds))
        throw new TypeError('Invalid CoSON mesh envelope');
    return toCoSONSegments(state.segmentAssembler.addMessage(envelope));
}

function toCoSONSegments(complete) {
    if (!complete) return null;
    const envelope = complete.message;
    const result = {
        messageId: complete.messageId,
        json: JSON.stringify(envelope.value),
        flags: envelope.flags,
        index: envelope.index == null ? null : new TextEncoder().encode(envelope.index),
        binaries: complete.segments
    };
    Object.defineProperty(result, 'segmentLease', { value: complete });
    return result;
}

export function releaseMeshSegments(state, segments) {
    state.segmentAssembler?.release(segments?.segmentLease || segments);
}

export function clearMeshSegments(state) {
    state?.segmentAssembler?.clear();
    if (state) delete state.segmentAssembler;
}
