import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import * as MP4Box from "mp4box";

import "./styles.css";


const CABINTUBE_PLAYER_VERSION = "0.20.0";


type QueueEntry = {
  id: string;
  url: string;
  title: string;
  channel: string | null;
  duration: number | null;
  durationText: string | null;
  thumbnail: string | null;
  addedAt: string;
};


type QueueResponse = {
  count: number;
  queue: QueueEntry[];
};


type LibraryVideoStatus =
  | "cloud"
  | "downloading"
  | "downloaded"
  | "error";


type LibraryVideo = QueueEntry & {
  source: "playlist" | "shortcut";
  playlistIndex: number | null;

  status: LibraryVideoStatus;
  autoCache: boolean;
  manualDownload: boolean;

  localVideoFile: string | null;
  localAudioFile: string | null;
  downloadError: string | null;

  discoveredAt: string;
  updatedAt: string;
};


type LibraryResponse = {
  success: boolean;
  playlistId: string;
  playlistUrl: string;
  lastSyncedAt: string | null;
  syncInProgress: boolean;
  syncIntervalMs: number;
  autoCacheCount: number;

  counts: {
    all: number;
    downloaded: number;
    cloud: number;
    downloading: number;
  };

  downloaded: LibraryVideo[];
  cloud: LibraryVideo[];
  videos: LibraryVideo[];
};


type PlaybackResponse = {
  success: boolean;

  playback: {
    id: string;
    title: string;
    duration: number | null;

    video: {
      formatId: string;
      ext: string | null;
      codec: string | null;
      width: number | null;
      height: number | null;
      fps: number | null;
      bitrate: number | null;
      filesize: number | null;
      url: string;
    };

    audio: {
      formatId: string;
      ext: string | null;
      codec: string | null;
      bitrate: number | null;
      filesize: number | null;
      url: string;
    };
  };
};


type StreamStatus =
  | "idle"
  | "loading"
  | "buffering"
  | "seeking"
  | "playing"
  | "paused"
  | "ready"
  | "stopped"
  | "error";


type StreamState = {
  status: StreamStatus;
  message: string | null;

  currentSeconds: number;
  durationSeconds: number | null;

  renderedFrames: number;
  droppedFrames: number;
  audioBlocks: number;
  audioUnderruns: number;

  videoBytes: number;
  audioBytes: number;

  videoBufferedBatches: number;
  audioBufferedBatches: number;

  videoCodec: string | null;
  audioCodec: string | null;

  width: number | null;
  height: number | null;

  sampleRate: number | null;
  channels: number | null;

  initialOffsetMs: number | null;
  seekMode: string | null;
};


type MP4Buffer = ArrayBuffer & {
  fileStart: number;
};


type SampleBatch = {
  samples: any[];
  releaseBefore: number;
};


type AsyncQueue<T> = {
  push: (item: T) => void;
  end: () => void;
  fail: (error: Error) => void;
  shift: () => Promise<T | null>;
  readonly size: number;
};


type TrackReady = {
  track: any;
  mp4File: any;
  seekMode: "start" | "direct" | "scan";
  seekTime: number;
};


type ProgressiveExtractor = {
  queue: AsyncQueue<SampleBatch>;
  ready: Promise<TrackReady>;
  done: Promise<void>;
  mp4File: any;
  getBytesLoaded: () => number;
};


type ActiveSession = {
  videoId: string;
  controller: AbortController;
  audioContext: any;
  gainNode: any;
  task: Promise<void>;
  stopReason: "stop" | "seek" | null;
};


function sleep(
  milliseconds: number
): Promise<void> {
  return new Promise(
    (resolve) => {
      setTimeout(
        resolve,
        milliseconds
      );
    }
  );
}


function nextAnimationFrame(): Promise<void> {
  return new Promise(
    (resolve) => {
      requestAnimationFrame(
        () => resolve()
      );
    }
  );
}


function throwIfAborted(
  signal: AbortSignal
) {
  if (signal.aborted) {
    throw new DOMException(
      "Playback gestoppt",
      "AbortError"
    );
  }
}


function isAbortError(
  error: unknown
): boolean {
  return (
    error instanceof DOMException &&
    error.name === "AbortError"
  );
}


function clamp(
  value: number,
  minimum: number,
  maximum: number
): number {
  return Math.min(
    maximum,
    Math.max(
      minimum,
      value
    )
  );
}


function toUint8Array(
  value: any
): Uint8Array {
  if (value instanceof Uint8Array) {
    return value;
  }

  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }

  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(
      value.buffer,
      value.byteOffset,
      value.byteLength
    );
  }

  throw new Error(
    "Binärdaten konnten nicht in Uint8Array umgewandelt werden"
  );
}


function sampleIsKey(
  sample: any
): boolean {
  return (
    sample?.is_sync === true ||
    sample?.is_rap === true
  );
}


function sampleTimestampUs(
  sample: any,
  fallbackTimescale: number
): number {
  const timescale =
    sample.timescale ??
    fallbackTimescale ??
    1;

  return Math.round(
    ((sample.cts ?? 0) / timescale) *
    1_000_000
  );
}


function sampleDurationUs(
  sample: any,
  fallbackTimescale: number
): number {
  const timescale =
    sample.timescale ??
    fallbackTimescale ??
    1;

  return Math.max(
    1,
    Math.round(
      ((sample.duration ?? 0) / timescale) *
      1_000_000
    )
  );
}


function createAsyncQueue<T>(
  onSizeChange?: (size: number) => void
): AsyncQueue<T> {
  const items: T[] = [];

  const waiters: Array<{
    resolve: (value: T | null) => void;
    reject: (error: Error) => void;
  }> = [];

  let ended = false;
  let queueError: Error | null = null;

  function notifySize() {
    onSizeChange?.(
      items.length
    );
  }

  return {
    push(
      item: T
    ) {
      if (ended) {
        return;
      }

      const waiter =
        waiters.shift();

      if (waiter) {
        waiter.resolve(item);
        return;
      }

      items.push(item);
      notifySize();
    },


    end() {
      if (ended) {
        return;
      }

      ended = true;

      while (waiters.length > 0) {
        waiters.shift()?.resolve(null);
      }
    },


    fail(
      error: Error
    ) {
      if (ended) {
        return;
      }

      queueError = error;
      ended = true;

      while (waiters.length > 0) {
        waiters.shift()?.reject(error);
      }
    },


    async shift(): Promise<T | null> {
      if (items.length > 0) {
        const item =
          items.shift() ??
          null;

        notifySize();
        return item;
      }

      if (queueError) {
        throw queueError;
      }

      if (ended) {
        return null;
      }

      return new Promise<T | null>(
        (resolve, reject) => {
          waiters.push({
            resolve,
            reject
          });
        }
      );
    },


    get size() {
      return items.length;
    }
  };
}


function findAvcC(
  root: any
): any | null {
  const visited =
    new Set<any>();

  function search(
    value: any,
    depth: number
  ): any | null {
    if (
      value === null ||
      value === undefined
    ) {
      return null;
    }

    if (typeof value !== "object") {
      return null;
    }

    if (
      value instanceof ArrayBuffer ||
      ArrayBuffer.isView(value)
    ) {
      return null;
    }

    if (visited.has(value)) {
      return null;
    }

    visited.add(value);

    if (
      typeof value.configurationVersion === "number" &&
      typeof value.AVCProfileIndication === "number" &&
      typeof value.AVCLevelIndication === "number" &&
      value.SPS &&
      value.PPS
    ) {
      return value;
    }

    if (depth <= 0) {
      return null;
    }

    let children: any[] = [];

    try {
      children = Object.values(value);
    } catch {
      return null;
    }

    for (const child of children) {
      const found = search(
        child,
        depth - 1
      );

      if (found) {
        return found;
      }
    }

    return null;
  }

  return search(
    root,
    10
  );
}


function buildAvcCDescription(
  avcC: any
): Uint8Array {
  const spsEntries = Array.from(avcC.SPS ?? []) as any[];
  const ppsEntries = Array.from(avcC.PPS ?? []) as any[];

  const spsData =
    spsEntries.map(
      (entry) =>
        toUint8Array(entry.data)
    );

  const ppsData =
    ppsEntries.map(
      (entry) =>
        toUint8Array(entry.data)
    );

  const extension =
    avcC.ext
      ? toUint8Array(avcC.ext)
      : new Uint8Array(0);

  let totalLength = 7;

  for (const data of spsData) {
    totalLength +=
      2 + data.byteLength;
  }

  for (const data of ppsData) {
    totalLength +=
      2 + data.byteLength;
  }

  totalLength +=
    extension.byteLength;

  const result =
    new Uint8Array(totalLength);

  let offset = 0;

  result[offset++] =
    avcC.configurationVersion ??
    1;

  result[offset++] =
    avcC.AVCProfileIndication ??
    0;

  result[offset++] =
    avcC.profile_compatibility ??
    0;

  result[offset++] =
    avcC.AVCLevelIndication ??
    0;

  result[offset++] =
    0xfc |
    (avcC.lengthSizeMinusOne ?? 3);

  result[offset++] =
    0xe0 |
    (spsData.length & 0x1f);

  for (const data of spsData) {
    result[offset++] =
      (data.byteLength >> 8) &
      0xff;

    result[offset++] =
      data.byteLength &
      0xff;

    result.set(
      data,
      offset
    );

    offset +=
      data.byteLength;
  }

  result[offset++] =
    ppsData.length &
    0xff;

  for (const data of ppsData) {
    result[offset++] =
      (data.byteLength >> 8) &
      0xff;

    result[offset++] =
      data.byteLength &
      0xff;

    result.set(
      data,
      offset
    );

    offset +=
      data.byteLength;
  }

  if (extension.byteLength > 0) {
    result.set(
      extension,
      offset
    );
  }

  return result;
}


function buildAacAudioSpecificConfig(
  sampleRate: number,
  channels: number
): Uint8Array {
  const sampleRates = [
    96000,
    88200,
    64000,
    48000,
    44100,
    32000,
    24000,
    22050,
    16000,
    12000,
    11025,
    8000,
    7350
  ];

  const frequencyIndex =
    sampleRates.indexOf(sampleRate);

  if (frequencyIndex < 0) {
    throw new Error(
      `AAC Samplerate ${sampleRate} Hz wird noch nicht unterstützt`
    );
  }

  if (
    channels < 1 ||
    channels > 7
  ) {
    throw new Error(
      `AAC Kanalzahl ${channels} wird noch nicht unterstützt`
    );
  }

  const audioObjectType = 2;

  const config =
    (audioObjectType << 11) |
    (frequencyIndex << 7) |
    (channels << 3);

  return new Uint8Array([
    (config >> 8) & 0xff,
    config & 0xff
  ]);
}


function createProgressiveExtractor(
  mediaUrl: string,
  totalSize: number | null,
  trackType: "video" | "audio",
  startSeconds: number,
  useRapForSeek: boolean,
  signal: AbortSignal,
  onProgress: (bytes: number) => void
): ProgressiveExtractor {
  /*
   * v0.6.3 stability strategy:
   *
   * Do NOT stop/start MP4Box for backpressure.
   * stop() only stops sample callbacks; appendBuffer() may continue feeding
   * parser data. In practice that made the previous build vulnerable to a
   * deadlock/starvation cycle where audio continued while video stopped.
   *
   * Instead we keep MP4Box running and throttle the HTTP Range reader.
   * Smaller Range chunks limit how many samples one appendBuffer() can burst
   * into the queue.
   */
  const CHUNK_SIZE =
    trackType === "video"
      ? 256 * 1024
      : 128 * 1024;

  const SAMPLES_PER_BATCH =
    trackType === "video"
      ? 18
      : 32;

  const HIGH_WATER_BATCHES =
    trackType === "video"
      ? 10
      : 20;

  const mp4File: any =
    MP4Box.createFile();

  const queue =
    createAsyncQueue<SampleBatch>();

  let bytesLoaded = 0;
  let fallbackDeliveredSamples = 0;
  let track: any = null;
  let readySettled = false;
  let forcedNextOffset: number | null = null;
  let forcedOffsetPending = false;

  let seekMode: "start" | "direct" | "scan" =
    startSeconds > 0
      ? "scan"
      : "start";

  let seekTime = startSeconds;

  const targetTimestampUs =
    Math.round(
      startSeconds *
      1_000_000
    );

  /*
   * For scan fallback we do not queue/decode the entire movie from zero.
   * Audio starts near the requested timestamp. Video keeps only the latest
   * GOP before the requested timestamp so the decoder still receives a real
   * keyframe and the dependent delta frames that follow it.
   */
  let scanReached =
    startSeconds <= 0;

  let scanVideoGop: any[] = [];

  let readyResolve!: (value: TrackReady) => void;
  let readyReject!: (error: Error) => void;

  const ready =
    new Promise<TrackReady>(
      (resolve, reject) => {
        readyResolve = resolve;
        readyReject = reject;
      }
    );

  function failReady(
    error: Error
  ) {
    if (readySettled) {
      return;
    }

    readySettled = true;
    readyReject(error);
  }

  mp4File.onError =
    (message: string) => {
      const error =
        new Error(
          `${trackType} MP4Box: ${message}`
        );

      failReady(error);
      queue.fail(error);
    };

  mp4File.onReady =
    (info: any) => {
      if (trackType === "video") {
        track =
          info.videoTracks?.[0] ??
          info.tracks.find(
            (candidate: any) =>
              candidate.type === "video"
          );
      } else {
        track =
          info.audioTracks?.[0] ??
          info.tracks.find(
            (candidate: any) =>
              candidate.type === "audio"
          );
      }

      if (!track) {
        const error =
          new Error(
            `Kein ${trackType}-Track gefunden`
          );

        failReady(error);
        queue.fail(error);
        return;
      }

      mp4File.setExtractionOptions(
        track.id,
        null,
        {
          nbSamples:
            SAMPLES_PER_BATCH,
          rapAlignement:
            false
        }
      );

      if (
        startSeconds > 0 &&
        typeof mp4File.seek === "function"
      ) {
        try {
          const result =
            mp4File.seek(
              startSeconds,
              useRapForSeek
            );

          const offset =
            typeof result === "number"
              ? result
              : result?.offset;

          const resultTime =
            typeof result === "object" &&
            result !== null &&
            typeof result.time === "number"
              ? result.time
              : startSeconds;

          const maximumBacktrack =
            trackType === "video"
              ? 15
              : 3;

          if (
            typeof offset === "number" &&
            Number.isFinite(offset) &&
            offset > 0 &&
            resultTime >=
              Math.max(
                0,
                startSeconds -
                  maximumBacktrack
              ) &&
            resultTime <=
              startSeconds + 1
          ) {
            forcedNextOffset = offset;
            forcedOffsetPending = true;
            seekMode = "direct";
            seekTime = resultTime;
            scanReached = true;
          } else {
            try {
              mp4File.seek(0, false);
            } catch {
              // Sequential scan fallback.
            }

            seekMode = "scan";
            seekTime = startSeconds;
            scanReached = false;
          }
        } catch (error) {
          console.warn(
            `${trackType} MP4Box direct seek failed; scanning from start`,
            error
          );

          try {
            mp4File.seek(0, false);
          } catch {
            // Sequential scan fallback.
          }

          seekMode = "scan";
          seekTime = startSeconds;
          scanReached = false;
        }
      }

      mp4File.start();

      if (!readySettled) {
        readySettled = true;

        readyResolve({
          track,
          mp4File,
          seekMode,
          seekTime
        });
      }
    };

  mp4File.onSamples =
    (
      id: number,
      _user: unknown,
      samples: any[]
    ) => {
      if (samples.length === 0) {
        return;
      }

      fallbackDeliveredSamples +=
        samples.length;

      let releaseBefore =
        fallbackDeliveredSamples;

      try {
        const internalTrack =
          typeof mp4File.getTrackById === "function"
            ? mp4File.getTrackById(id)
            : null;

        if (
          typeof internalTrack?.nextSample === "number"
        ) {
          releaseBefore =
            internalTrack.nextSample;
        }
      } catch {
        // Fallback counter is sufficient.
      }

      let samplesToQueue =
        samples;

      if (
        startSeconds > 0 &&
        seekMode === "scan" &&
        !scanReached
      ) {
        if (trackType === "audio") {
          const startIndex =
            samples.findIndex(
              (sample: any) =>
                sampleTimestampUs(
                  sample,
                  track?.timescale ?? 1
                ) >=
                targetTimestampUs -
                  50_000
            );

          if (startIndex < 0) {
            return;
          }

          scanReached = true;
          samplesToQueue =
            samples.slice(startIndex);

        } else {
          samplesToQueue = [];

          for (
            let index = 0;
            index < samples.length;
            index++
          ) {
            const sample =
              samples[index];

            const timestamp =
              sampleTimestampUs(
                sample,
                track?.timescale ?? 1
              );

            if (
              timestamp <
              targetTimestampUs
            ) {
              if (sampleIsKey(sample)) {
                scanVideoGop = [
                  sample
                ];
              } else if (
                scanVideoGop.length > 0
              ) {
                scanVideoGop.push(
                  sample
                );
              }

              continue;
            }

            if (
              scanVideoGop.length > 0
            ) {
              samplesToQueue = [
                ...scanVideoGop,
                ...samples.slice(index)
              ];

              scanVideoGop = [];
              scanReached = true;
              break;
            }

            if (sampleIsKey(sample)) {
              samplesToQueue =
                samples.slice(index);

              scanReached = true;
              break;
            }
          }

          if (!scanReached) {
            return;
          }
        }
      }

      if (
        samplesToQueue.length === 0
      ) {
        return;
      }

      queue.push({
        samples:
          samplesToQueue,
        releaseBefore
      });
    };

  const done =
    (async () => {
      let offset = 0;
      let knownTotal = totalSize;

      const fetchedOffsets =
        new Set<number>();

      try {
        while (
          knownTotal === null ||
          offset < knownTotal
        ) {
          throwIfAborted(signal);

          /*
           * Backpressure lives here: do not download another Range while the
           * consumer still has enough sample batches. MP4Box remains started.
           */
          while (
            queue.size >=
            HIGH_WATER_BATCHES
          ) {
            throwIfAborted(signal);
            await sleep(20);
          }

          if (
            fetchedOffsets.has(offset)
          ) {
            offset +=
              CHUNK_SIZE;
          }

          fetchedOffsets.add(offset);

          let end =
            offset +
            CHUNK_SIZE -
            1;

          if (
            knownTotal !== null &&
            end >= knownTotal
          ) {
            end =
              knownTotal - 1;
          }

          const response =
            await fetch(
              mediaUrl,
              {
                headers: {
                  Range:
                    `bytes=${offset}-${end}`
                },
                signal
              }
            );

          if (
            response.status !== 206 &&
            response.status !== 200
          ) {
            throw new Error(
              `${trackType} Media HTTP ${response.status}`
            );
          }

          if (
            response.status === 200 &&
            offset !== 0
          ) {
            throw new Error(
              `${trackType} Server ignoriert Range Request`
            );
          }

          const contentRange =
            response.headers.get(
              "content-range"
            );

          if (
            knownTotal === null &&
            contentRange
          ) {
            const match =
              contentRange.match(
                /\/(\d+)$/
              );

            if (match) {
              knownTotal =
                Number(match[1]);
            }
          }

          const buffer = (await response.arrayBuffer()) as MP4Buffer;

          if (
            buffer.byteLength === 0
          ) {
            break;
          }

          buffer.fileStart =
            offset;

          bytesLoaded +=
            buffer.byteLength;

          onProgress(bytesLoaded);

          const nextOffset =
            mp4File.appendBuffer(
              buffer
            );

          const sequentialOffset =
            offset +
            buffer.byteLength;

          if (
            forcedOffsetPending &&
            forcedNextOffset !== null
          ) {
            forcedOffsetPending = false;

            if (
              forcedNextOffset >
              sequentialOffset
            ) {
              offset =
                forcedNextOffset;
              continue;
            }
          }

          if (
            response.status === 200
          ) {
            break;
          }

          if (
            typeof nextOffset === "number" &&
            Number.isFinite(nextOffset) &&
            nextOffset >= 0 &&
            nextOffset !== offset &&
            !fetchedOffsets.has(nextOffset)
          ) {
            offset = nextOffset;
          } else {
            offset =
              sequentialOffset;
          }

          if (
            knownTotal !== null &&
            offset >= knownTotal
          ) {
            break;
          }
        }

        throwIfAborted(signal);

        mp4File.flush();

        if (!readySettled) {
          throw new Error(
            `${trackType} MP4Box wurde nicht ready`
          );
        }

        queue.end();

      } catch (error) {
        const normalized =
          error instanceof Error
            ? error
            : new Error(String(error));

        failReady(normalized);
        queue.fail(normalized);
        throw normalized;
      }
    })();

  return {
    queue,
    ready,
    done,
    mp4File,
    getBytesLoaded:
      () => bytesLoaded
  };
}


async function takeInitialBatches(
  queue: AsyncQueue<SampleBatch>,
  wantedSamples: number,
  signal: AbortSignal
): Promise<SampleBatch[]> {
  const batches: SampleBatch[] = [];
  let sampleCount = 0;

  while (
    sampleCount < wantedSamples
  ) {
    throwIfAborted(signal);

    const batch =
      await queue.shift();

    if (!batch) {
      break;
    }

    batches.push(batch);

    sampleCount +=
      batch.samples.length;
  }

  return batches;
}


function flattenBatches(
  batches: SampleBatch[]
): any[] {
  const result: any[] = [];

  for (const batch of batches) {
    result.push(
      ...batch.samples
    );
  }

  return result;
}


function releaseBatch(
  mp4File: any,
  trackId: number,
  batch: SampleBatch
) {
  if (
    typeof mp4File.releaseUsedSamples !==
    "function"
  ) {
    return;
  }

  try {
    mp4File.releaseUsedSamples(
      trackId,
      batch.releaseBefore
    );
  } catch (error) {
    console.warn(
      "releaseUsedSamples failed",
      error
    );
  }
}


async function waitForDecodeWindow(
  audioContext: any,
  sharedStartTime: number,
  relativeSeconds: number,
  maxAheadSeconds: number,
  signal: AbortSignal
) {
  while (
    sharedStartTime +
      relativeSeconds -
      audioContext.currentTime >
    maxAheadSeconds
  ) {
    throwIfAborted(signal);
    await sleep(25);
  }
}


async function runAudioPipeline(
  initialBatches: SampleBatch[],
  extractor: ProgressiveExtractor,
  track: any,
  audioContext: any,
  gainNode: any,
  playbackBaseTimestampUs: number,
  sharedStartTime: number,
  signal: AbortSignal,
  onScheduled: (
    count: number,
    underruns: number
  ) => void
): Promise<void> {
  const codec =
    track.codec;

  const sampleRate =
    track.audio?.sample_rate;

  const channels =
    track.audio?.channel_count;

  if (!codec) {
    throw new Error(
      "Audio Codec fehlt"
    );
  }

  if (
    typeof sampleRate !== "number" ||
    sampleRate <= 0
  ) {
    throw new Error(
      "Audio Samplerate fehlt"
    );
  }

  if (
    typeof channels !== "number" ||
    channels <= 0
  ) {
    throw new Error(
      "Audio Kanalzahl fehlt"
    );
  }

  const description =
    buildAacAudioSpecificConfig(
      sampleRate,
      channels
    );

  const AudioDecoderClass =
    (globalThis as any).AudioDecoder;

  const EncodedAudioChunkClass =
    (globalThis as any).EncodedAudioChunk;

  if (
    typeof AudioDecoderClass !== "function" ||
    typeof EncodedAudioChunkClass !== "function"
  ) {
    throw new Error(
      "AudioDecoder ist nicht verfügbar"
    );
  }

  const config = {
    codec,
    sampleRate,
    numberOfChannels:
      channels,
    description
  };

  const support =
    await AudioDecoderClass.isConfigSupported(
      config
    );

  if (!support.supported) {
    throw new Error(
      `Audio Codec ${codec} wird nicht unterstützt`
    );
  }

  const outputQueue =
    createAsyncQueue<any>();

  let decoderFailure: Error | null =
    null;

  const decoder =
    new AudioDecoderClass({
      output: (
        audioData: any
      ) => {
        if (signal.aborted) {
          audioData.close();
          return;
        }

        if (
          audioData.timestamp <
          playbackBaseTimestampUs -
            20_000
        ) {
          audioData.close();
          return;
        }

        outputQueue.push(
          audioData
        );
      },

      error: (
        errorValue: any
      ) => {
        const normalized =
          errorValue instanceof Error
            ? errorValue
            : new Error(String(errorValue));

        decoderFailure =
          normalized;

        outputQueue.fail(
          normalized
        );
      }
    });

  decoder.configure(
    support.config ??
    config
  );

  let scheduledCount = 0;
  let underruns = 0;
  let lastScheduledEnd =
    sharedStartTime;

  const schedulerPromise =
    (async () => {
      while (true) {
        throwIfAborted(signal);

        const audioData =
          await outputQueue.shift();

        if (!audioData) {
          break;
        }

        try {
          const relativeSeconds =
            (audioData.timestamp -
              playbackBaseTimestampUs) /
            1_000_000;

          if (
            relativeSeconds <
            -0.02
          ) {
            continue;
          }

          await waitForDecodeWindow(
            audioContext,
            sharedStartTime,
            relativeSeconds,
            6,
            signal
          );

          const audioBuffer =
            audioContext.createBuffer(
              audioData.numberOfChannels,
              audioData.numberOfFrames,
              audioData.sampleRate
            );

          for (
            let channel = 0;
            channel < audioData.numberOfChannels;
            channel++
          ) {
            const destination =
              audioBuffer.getChannelData(
                channel
              );

            audioData.copyTo(
              destination,
              {
                planeIndex:
                  channel,
                format:
                  "f32-planar"
              }
            );
          }

          const source =
            audioContext.createBufferSource();

          source.buffer =
            audioBuffer;

          source.connect(
            gainNode
          );

          const intendedTime =
            sharedStartTime +
            Math.max(
              0,
              relativeSeconds
            );

          let actualTime =
            intendedTime;

          if (
            actualTime <
            audioContext.currentTime +
              0.005
          ) {
            underruns++;
            actualTime =
              audioContext.currentTime +
              0.005;
          }

          source.start(
            actualTime
          );

          lastScheduledEnd =
            Math.max(
              lastScheduledEnd,
              actualTime +
                audioBuffer.duration
            );

          scheduledCount++;

          if (
            scheduledCount % 20 === 0
          ) {
            onScheduled(
              scheduledCount,
              underruns
            );
          }

        } finally {
          audioData.close();
        }
      }
    })();

  async function processBatch(
    batch: SampleBatch
  ) {
    try {
      for (const sample of batch.samples) {
        throwIfAborted(signal);

        const timestamp =
          sampleTimestampUs(
            sample,
            track.timescale
          );

        const relativeSeconds =
          (timestamp -
            playbackBaseTimestampUs) /
          1_000_000;

        if (
          relativeSeconds >
          -1
        ) {
          await waitForDecodeWindow(
            audioContext,
            sharedStartTime,
            relativeSeconds,
            7,
            signal
          );
        }

        while (
          decoder.decodeQueueSize > 20 ||
          outputQueue.size > 80
        ) {
          throwIfAborted(signal);
          await sleep(5);
        }

        const chunk =
          new EncodedAudioChunkClass({
            type: "key",
            timestamp,
            duration:
              sampleDurationUs(
                sample,
                track.timescale
              ),
            data:
              toUint8Array(
                sample.data
              )
          });

        decoder.decode(chunk);
      }

    } finally {
      releaseBatch(
        extractor.mp4File,
        track.id,
        batch
      );
    }
  }

  try {
    for (const batch of initialBatches) {
      await processBatch(batch);
    }

    while (true) {
      throwIfAborted(signal);

      const batch =
        await extractor.queue.shift();

      if (!batch) {
        break;
      }

      await processBatch(batch);
    }

    await decoder.flush();

    if (decoderFailure) {
      throw decoderFailure;
    }

    outputQueue.end();
    await schedulerPromise;

    while (
      audioContext.currentTime <
      lastScheduledEnd
    ) {
      throwIfAborted(signal);
      await sleep(25);
    }

    onScheduled(
      scheduledCount,
      underruns
    );

  } finally {
    outputQueue.end();

    if (decoder.state !== "closed") {
      try {
        decoder.close();
      } catch {
        // Ignore cleanup error.
      }
    }
  }
}


async function runVideoPipeline(
  initialBatches: SampleBatch[],
  extractor: ProgressiveExtractor,
  track: any,
  canvas: HTMLCanvasElement,
  audioContext: any,
  playbackBaseTimestampUs: number,
  sharedStartTime: number,
  signal: AbortSignal,
  onFrames: (
    rendered: number,
    dropped: number
  ) => void
): Promise<void> {
  const initialSamples =
    flattenBatches(
      initialBatches
    );

  const firstKeySample =
    initialSamples.find(
      (sample) =>
        sampleIsKey(sample)
    );

  if (!firstKeySample) {
    throw new Error(
      "Kein Video-Keyframe im Startbuffer gefunden"
    );
  }

  const avcC =
    findAvcC(
      firstKeySample.description
    ) ??
    findAvcC(
      extractor.mp4File.moov
    );

  if (!avcC) {
    throw new Error(
      "avcC wurde nicht gefunden"
    );
  }

  const codec =
    track.codec;

  const width =
    track.video?.width;

  const height =
    track.video?.height;

  if (!codec) {
    throw new Error(
      "Video Codec fehlt"
    );
  }

  if (!width || !height) {
    throw new Error(
      "Video Auflösung fehlt"
    );
  }

  const description =
    buildAvcCDescription(
      avcC
    );

  const VideoDecoderClass =
    (globalThis as any).VideoDecoder;

  const EncodedVideoChunkClass =
    (globalThis as any).EncodedVideoChunk;

  if (
    typeof VideoDecoderClass !== "function" ||
    typeof EncodedVideoChunkClass !== "function"
  ) {
    throw new Error(
      "VideoDecoder ist nicht verfügbar"
    );
  }

  const config = {
    codec,
    codedWidth:
      width,
    codedHeight:
      height,
    description
  };

  const support =
    await VideoDecoderClass.isConfigSupported(
      config
    );

  if (!support.supported) {
    throw new Error(
      `Video Codec ${codec} wird nicht unterstützt`
    );
  }

  canvas.width = width;
  canvas.height = height;

  const context =
    canvas.getContext("2d");

  if (!context) {
    throw new Error(
      "Canvas 2D Context konnte nicht erstellt werden"
    );
  }

  const frames: any[] = [];

  let decoderFinished = false;
  let renderedFrames = 0;
  let droppedFrames = 0;
  let decoderFailure: Error | null = null;

  const decoder =
    new VideoDecoderClass({
      output: (
        frame: any
      ) => {
        if (signal.aborted) {
          frame.close();
          return;
        }

        if (
          frame.timestamp <
          playbackBaseTimestampUs -
            20_000
        ) {
          frame.close();
          return;
        }

        frames.push(frame);

        frames.sort(
          (a, b) =>
            a.timestamp -
            b.timestamp
        );
      },

      error: (
        errorValue: any
      ) => {
        decoderFailure =
          errorValue instanceof Error
            ? errorValue
            : new Error(String(errorValue));
      }
    });

  decoder.configure(
    support.config ??
    config
  );

  const renderPromise =
    (async () => {
      try {
        while (
          !decoderFinished ||
          frames.length > 0
        ) {
          throwIfAborted(signal);

          if (
            audioContext.currentTime <
            sharedStartTime
          ) {
            await nextAnimationFrame();
            continue;
          }

          const currentMediaTimestampUs =
            playbackBaseTimestampUs +
            (audioContext.currentTime -
              sharedStartTime) *
              1_000_000;

          let frameToRender: any =
            null;

          while (
            frames.length > 0 &&
            frames[0].timestamp <=
              currentMediaTimestampUs +
                4_000
          ) {
            const dueFrame =
              frames.shift();

            if (frameToRender) {
              frameToRender.close();
              droppedFrames++;
            }

            frameToRender =
              dueFrame;
          }

          if (frameToRender) {
            context.drawImage(
              frameToRender,
              0,
              0,
              canvas.width,
              canvas.height
            );

            frameToRender.close();
            renderedFrames++;

            if (
              renderedFrames % 15 === 0
            ) {
              onFrames(
                renderedFrames,
                droppedFrames
              );
            }
          }

          await nextAnimationFrame();
        }

      } finally {
        for (const frame of frames) {
          try {
            frame.close();
          } catch {
            // Ignore.
          }
        }

        frames.length = 0;
      }
    })();

  let started = false;

  async function processBatch(
    batch: SampleBatch
  ) {
    try {
      for (const sample of batch.samples) {
        throwIfAborted(signal);

        if (!started) {
          if (!sampleIsKey(sample)) {
            continue;
          }

          started = true;
        }

        const timestamp =
          sampleTimestampUs(
            sample,
            track.timescale
          );

        const relativeSeconds =
          (timestamp -
            playbackBaseTimestampUs) /
          1_000_000;

        if (
          relativeSeconds >
          -1
        ) {
          await waitForDecodeWindow(
            audioContext,
            sharedStartTime,
            relativeSeconds,
            5,
            signal
          );
        }

        while (
          decoder.decodeQueueSize > 6 ||
          frames.length > 12
        ) {
          throwIfAborted(signal);
          await sleep(5);
        }

        const chunk =
          new EncodedVideoChunkClass({
            type:
              sampleIsKey(sample)
                ? "key"
                : "delta",
            timestamp,
            duration:
              sampleDurationUs(
                sample,
                track.timescale
              ),
            data:
              toUint8Array(
                sample.data
              )
          });

        decoder.decode(chunk);
      }

    } finally {
      releaseBatch(
        extractor.mp4File,
        track.id,
        batch
      );
    }
  }

  try {
    for (const batch of initialBatches) {
      await processBatch(batch);
    }

    while (true) {
      throwIfAborted(signal);

      const batch =
        await extractor.queue.shift();

      if (!batch) {
        break;
      }

      await processBatch(batch);
    }

    await decoder.flush();

    if (decoderFailure) {
      throw decoderFailure;
    }

    decoderFinished = true;
    await renderPromise;

    onFrames(
      renderedFrames,
      droppedFrames
    );

  } finally {
    decoderFinished = true;

    if (decoder.state !== "closed") {
      try {
        decoder.close();
      } catch {
        // Ignore cleanup.
      }
    }
  }
}


function formatTime(
  seconds: number
): string {
  if (
    !Number.isFinite(seconds) ||
    seconds < 0
  ) {
    return "00:00";
  }

  const total =
    Math.floor(seconds);

  const hours =
    Math.floor(total / 3600);

  const minutes =
    Math.floor(
      (total % 3600) / 60
    );

  const secs =
    total % 60;

  if (hours > 0) {
    return (
      String(hours).padStart(2, "0") +
      ":" +
      String(minutes).padStart(2, "0") +
      ":" +
      String(secs).padStart(2, "0")
    );
  }

  return (
    String(minutes).padStart(2, "0") +
    ":" +
    String(secs).padStart(2, "0")
  );
}


// User-facing overlay for loading / seeking states.
function CabinTubeLoadingOverlay({
  visible,
  label,
}: {
  visible: boolean;
  label: string;
}) {
  if (!visible) {
    return null;
  }

  return (
    <div
      className="playerOverlay playerOverlayLoading"
      aria-live="polite"
    >
      <div className="loadingSpinner" />
      <div className="loadingLabel">
        {label}
      </div>
    </div>
  );
}

function App() {
  const canvasRef =
    useRef<HTMLCanvasElement | null>(
      null
    );

  const playerShellRef =
    useRef<HTMLDivElement | null>(
      null
    );

  const activeSessionRef =
    useRef<ActiveSession | null>(
      null
    );

  const playbackInfoRef =
    useRef<PlaybackResponse["playback"] | null>(
      null
    );

  const [queue, setQueue] =
    useState<QueueEntry[]>([]);


  const [library, setLibrary] =
    useState<LibraryResponse | null>(
      null
    );

  const [libraryLoading, setLibraryLoading] =
    useState(true);

  const [pendingPlayId, setPendingPlayId] =
    useState<string | null>(null);

  const [loading, setLoading] =
    useState(true);

  const [error, setError] =
    useState<string | null>(null);

  const [playingId, setPlayingId] =
    useState<string | null>(null);

  const [playbackInfo, setPlaybackInfo] =
    useState<PlaybackResponse["playback"] | null>(null);

  const [volume, setVolume] =
    useState(0.85);

  const [isFullscreen, setIsFullscreen] =
    useState(false);

  const [seekDraft, setSeekDraft] =
    useState<number | null>(null);

  const [streamState, setStreamState] =
    useState<StreamState>({
      status: "idle",
      message: null,
      currentSeconds: 0,
      durationSeconds: null,
      renderedFrames: 0,
      droppedFrames: 0,
      audioBlocks: 0,
      audioUnderruns: 0,
      videoBytes: 0,
      audioBytes: 0,
      videoBufferedBatches: 0,
      audioBufferedBatches: 0,
      videoCodec: null,
      audioCodec: null,
      width: null,
      height: null,
      sampleRate: null,
      channels: null,
      initialOffsetMs: null,
      seekMode: null
    });


  async function loadQueue() {
    try {
      setLoading(true);
      setError(null);

      const response =
        await fetch("/api/queue");

      if (!response.ok) {
        throw new Error(
          `HTTP ${response.status}`
        );
      }

      const data = (await response.json()) as QueueResponse;

      setQueue(data.queue);

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Unknown error"
      );

    } finally {
      setLoading(false);
    }
  }



  async function fetchLibrary():
    Promise<LibraryResponse> {
    const response =
      await fetch(
        "/api/library",
        {
          cache: "no-store"
        }
      );

    if (!response.ok) {
      throw new Error(
        `Library HTTP ${response.status}`
      );
    }

    return (
      await response.json()
    ) as LibraryResponse;
  }


  async function loadLibrary(
    showSpinner = false
  ) {
    try {
      if (showSpinner) {
        setLibraryLoading(true);
      }

      const data =
        await fetchLibrary();

      setLibrary(data);

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Library konnte nicht geladen werden"
      );

    } finally {
      if (showSpinner) {
        setLibraryLoading(false);
      }
    }
  }


  async function syncLibrary() {
    try {
      setError(null);

      const response =
        await fetch(
          "/api/library/sync",
          {
            method: "POST"
          }
        );

      if (!response.ok) {
        throw new Error(
          `Sync HTTP ${response.status}`
        );
      }

      await loadLibrary();

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Playlist Sync fehlgeschlagen"
      );
    }
  }


  async function downloadAndPlay(
    videoId: string
  ) {
    if (pendingPlayId) {
      return;
    }

    setPendingPlayId(
      videoId
    );

    setError(null);

    try {
      const response =
        await fetch(
          `/api/library/${encodeURIComponent(videoId)}/download`,
          {
            method:
              "POST"
          }
        );

      if (!response.ok) {
        const body =
          await response
            .json()
            .catch(
              () => null
            ) as
              | {
                  error?: string;
                }
              | null;

        throw new Error(
          body?.error ??
          `Download HTTP ${response.status}`
        );
      }

      /*
       * The backend downloads serially. Poll the library until
       * this video is ready, then start playback automatically.
       */
      for (
        let attempt = 0;
        attempt < 900;
        attempt++
      ) {
        await sleep(
          attempt === 0
            ? 250
            : 1000
        );

        const data =
          await fetchLibrary();

        setLibrary(
          data
        );

        const video =
          data.videos.find(
            (entry) =>
              entry.id ===
              videoId
          );

        if (!video) {
          throw new Error(
            "Video ist nicht mehr in der Library"
          );
        }

        if (
          video.status ===
            "downloaded"
        ) {
          setPendingPlayId(
            null
          );

          await startPlayback(
            videoId,
            0
          );

          return;
        }

        if (
          video.status ===
            "error"
        ) {
          throw new Error(
            video.downloadError ??
            "Download fehlgeschlagen"
          );
        }
      }

      throw new Error(
        "Download Timeout"
      );

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Download fehlgeschlagen"
      );

    } finally {
      setPendingPlayId(
        null
      );
    }
  }


  async function removeLocalVideo(
    videoId: string
  ) {
    const video =
      library?.videos.find(
        (entry) =>
          entry.id ===
          videoId
      );

    if (!video) {
      return;
    }

    const autoNote =
      video.autoCache
        ? "\n\nHinweis: Dieses Video gehört zum automatischen 5-Video-Cache und kann beim nächsten Playlist-Sync wieder geladen werden."
        : "";

    const confirmed =
      window.confirm(
        `Lokale Kopie löschen?\n\n${video.title}${autoNote}`
      );

    if (!confirmed) {
      return;
    }

    if (
      playingId ===
      videoId
    ) {
      await handleStop();
    }

    try {
      const response =
        await fetch(
          `/api/library/${encodeURIComponent(videoId)}/download`,
          {
            method:
              "DELETE"
          }
        );

      if (!response.ok) {
        const body =
          await response
            .json()
            .catch(
              () => null
            ) as
              | {
                  error?: string;
                }
              | null;

        throw new Error(
          body?.error ??
          `Delete HTTP ${response.status}`
        );
      }

      await loadLibrary();

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Lokale Datei konnte nicht gelöscht werden"
      );
    }
  }


  async function deleteFromQueue(videoId: string) {
    const video =
      queue.find((entry) => entry.id === videoId);

    if (!video) {
      return;
    }

    const confirmed =
      window.confirm(
        `Video löschen?\n\n${video.title}`
      );

    if (!confirmed) {
      return;
    }

    if (playingId === videoId) {
      await handleStop();
    }

    try {
      const response =
        await fetch(
          `/api/queue/${videoId}`,
          {
            method: "DELETE"
          }
        );

      if (!response.ok) {
        throw new Error(
          `HTTP ${response.status}`
        );
      }

      await loadQueue();

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Delete failed"
      );
    }
  }


  async function stopActiveSession(
    reason: "stop" | "seek"
  ) {
    const session =
      activeSessionRef.current;

    if (!session) {
      return;
    }

    session.stopReason =
      reason;

    session.controller.abort();

    try {
      await session.task;
    } catch {
      // The session handles its own abort/error state.
    }
  }


  async function playStreaming(
    playback: PlaybackResponse["playback"],
    audioContext: any,
    gainNode: any,
    signal: AbortSignal,
    startSeconds: number
  ) {
    const canvas =
      canvasRef.current;

    if (!canvas) {
      throw new Error(
        "Canvas wurde nicht gefunden"
      );
    }

    const duration =
      playback.duration;

    const safeStartSeconds =
      duration !== null
        ? clamp(
            startSeconds,
            0,
            Math.max(
              0,
              duration - 0.1
            )
          )
        : Math.max(
            0,
            startSeconds
          );

    const playbackBaseTimestampUs =
      Math.round(
        safeStartSeconds *
        1_000_000
      );

    setStreamState({
      status:
        safeStartSeconds > 0
          ? "seeking"
          : "loading",
      message:
        safeStartSeconds > 0
          ? `Springe zu ${formatTime(safeStartSeconds)}…`
          : "Video wird geladen…",
      currentSeconds:
        safeStartSeconds,
      durationSeconds:
        duration,
      renderedFrames: 0,
      droppedFrames: 0,
      audioBlocks: 0,
      audioUnderruns: 0,
      videoBytes: 0,
      audioBytes: 0,
      videoBufferedBatches: 0,
      audioBufferedBatches: 0,
      videoCodec:
        playback.video.codec,
      audioCodec:
        playback.audio.codec,
      width:
        playback.video.width,
      height:
        playback.video.height,
      sampleRate: null,
      channels: null,
      initialOffsetMs: null,
      seekMode: null
    });

    const videoExtractor =
      createProgressiveExtractor(
        playback.video.url,
        playback.video.filesize,
        "video",
        safeStartSeconds,
        true,
        signal,
        (bytes) => {
          setStreamState(
            (previous) => ({
              ...previous,
              videoBytes:
                bytes
            })
          );
        }
      );

    const audioExtractor =
      createProgressiveExtractor(
        playback.audio.url,
        playback.audio.filesize,
        "audio",
        safeStartSeconds,
        false,
        signal,
        (bytes) => {
          setStreamState(
            (previous) => ({
              ...previous,
              audioBytes:
                bytes
            })
          );
        }
      );

    const [
      videoReady,
      audioReady
    ] =
      await Promise.all([
        videoExtractor.ready,
        audioExtractor.ready
      ]);

    throwIfAborted(signal);

    setStreamState(
      (previous) => ({
        ...previous,
        status:
          "buffering",
        message:
          "Buffering…",
        videoCodec:
          videoReady.track.codec ??
          previous.videoCodec,
        audioCodec:
          audioReady.track.codec ??
          previous.audioCodec,
        width:
          videoReady.track.video?.width ??
          previous.width,
        height:
          videoReady.track.video?.height ??
          previous.height,
        sampleRate:
          audioReady.track.audio?.sample_rate ??
          null,
        channels:
          audioReady.track.audio?.channel_count ??
          null,
        seekMode:
          `${videoReady.seekMode}/${audioReady.seekMode}`
      })
    );

    const [
      initialVideoBatches,
      initialAudioBatches
    ] =
      await Promise.all([
        takeInitialBatches(
          videoExtractor.queue,
          90,
          signal
        ),
        takeInitialBatches(
          audioExtractor.queue,
          160,
          signal
        )
      ]);

    const initialVideoSamples =
      flattenBatches(
        initialVideoBatches
      );

    const initialAudioSamples =
      flattenBatches(
        initialAudioBatches
      );

    const firstVideoKey =
      initialVideoSamples.find(
        (sample) =>
          sampleIsKey(sample)
      );

    const firstAudioSample =
      initialAudioSamples.find(
        (sample) =>
          sampleTimestampUs(
            sample,
            audioReady.track.timescale
          ) >=
          playbackBaseTimestampUs -
            100_000
      ) ??
      initialAudioSamples[0];

    if (!firstVideoKey) {
      throw new Error(
        "Kein Video-Keyframe im Startbuffer"
      );
    }

    if (!firstAudioSample) {
      throw new Error(
        "Kein Audio-Sample im Startbuffer"
      );
    }

    const firstVideoVisibleSample =
      initialVideoSamples.find(
        (sample) =>
          sampleTimestampUs(
            sample,
            videoReady.track.timescale
          ) >=
          playbackBaseTimestampUs -
            20_000
      ) ??
      firstVideoKey;

    const firstVideoTimestampUs =
      sampleTimestampUs(
        firstVideoVisibleSample,
        videoReady.track.timescale
      );

    const firstAudioTimestampUs =
      sampleTimestampUs(
        firstAudioSample,
        audioReady.track.timescale
      );

    const initialOffsetMs =
      (firstVideoTimestampUs -
        firstAudioTimestampUs) /
      1000;

    const sharedStartTime =
      audioContext.currentTime +
      1.0;

    setStreamState(
      (previous) => ({
        ...previous,
        status:
          "playing",
        message:
          "Wiedergabe läuft…",
        currentSeconds:
          safeStartSeconds,
        initialOffsetMs
      })
    );

    const progressTimer =
      window.setInterval(
        () => {
          const elapsed =
            Math.max(
              0,
              audioContext.currentTime -
                sharedStartTime
            );

          const currentSeconds =
            safeStartSeconds +
            elapsed;

          setStreamState(
            (previous) => ({
              ...previous,
              currentSeconds:
                previous.durationSeconds !== null
                  ? Math.min(
                      currentSeconds,
                      previous.durationSeconds
                    )
                  : currentSeconds,
              videoBufferedBatches:
                videoExtractor.queue.size,
              audioBufferedBatches:
                audioExtractor.queue.size
            })
          );
        },
        200
      );

    try {
      const videoPromise =
        runVideoPipeline(
          initialVideoBatches,
          videoExtractor,
          videoReady.track,
          canvas,
          audioContext,
          playbackBaseTimestampUs,
          sharedStartTime,
          signal,
          (
            rendered,
            dropped
          ) => {
            setStreamState(
              (previous) => ({
                ...previous,
                renderedFrames:
                  rendered,
                droppedFrames:
                  dropped
              })
            );
          }
        );

      const audioPromise =
        runAudioPipeline(
          initialAudioBatches,
          audioExtractor,
          audioReady.track,
          audioContext,
          gainNode,
          playbackBaseTimestampUs,
          sharedStartTime,
          signal,
          (
            blocks,
            underruns
          ) => {
            setStreamState(
              (previous) => ({
                ...previous,
                audioBlocks:
                  blocks,
                audioUnderruns:
                  underruns
              })
            );
          }
        );

      await Promise.all([
        videoPromise,
        audioPromise,
        videoExtractor.done,
        audioExtractor.done
      ]);

      throwIfAborted(signal);

      const finalSeconds =
        safeStartSeconds +
        Math.max(
          0,
          audioContext.currentTime -
            sharedStartTime
        );

      if (
        duration !== null &&
        finalSeconds <
          duration - 1.5
      ) {
        throw new Error(
          `Playback-Pipeline endete zu früh bei ${formatTime(finalSeconds)} von ${formatTime(duration)}`
        );
      }

      setStreamState(
        (previous) => ({
          ...previous,
          status:
            "ready",
          message:
            "Video vollständig abgespielt.",
          currentSeconds:
            duration ??
            finalSeconds,
          videoBufferedBatches:
            0,
          audioBufferedBatches:
            0
        })
      );

    } finally {
      window.clearInterval(
        progressTimer
      );
    }
  }


  async function runSession(
    session: ActiveSession,
    playback: PlaybackResponse["playback"],
    startSeconds: number
  ) {
    try {
      const AudioContextClass =
        (globalThis as any).AudioContext ??
        (globalThis as any).webkitAudioContext;

      if (
        typeof AudioContextClass !== "function"
      ) {
        throw new Error(
          "AudioContext ist nicht verfügbar"
        );
      }

      const audioContext =
        session.audioContext ??
        new AudioContextClass();

      session.audioContext =
        audioContext;

      if (
        audioContext.state !==
        "running"
      ) {
        await audioContext.resume();
      }

      const gainNode =
        session.gainNode ??
        audioContext.createGain();

      gainNode.gain.value =
        volume;

      if (!session.gainNode) {
        gainNode.connect(
          audioContext.destination
        );
      }

      session.gainNode =
        gainNode;

      await playStreaming(
        playback,
        audioContext,
        gainNode,
        session.controller.signal,
        startSeconds
      );

    } catch (err) {
      if (
        session.controller.signal.aborted ||
        isAbortError(err)
      ) {
        if (
          session.stopReason === "stop"
        ) {
          setStreamState(
            (previous) => ({
              ...previous,
              status:
                "stopped",
              message:
                "Playback gestoppt."
            })
          );
        }

        return;
      }

      const message =
        err instanceof Error
          ? err.message
          : "Playback error";

      setError(message);

      setStreamState(
        (previous) => ({
          ...previous,
          status:
            "error",
          message
        })
      );

      session.controller.abort();

    } finally {
      if (
        session.audioContext &&
        session.audioContext.state !== "closed"
      ) {
        try {
          await session.audioContext.close();
        } catch {
          // Ignore cleanup.
        }
      }

      if (
        activeSessionRef.current ===
        session
      ) {
        activeSessionRef.current =
          null;

        setPlayingId(null);
      }
    }
  }


  async function resolvePlayback(
    videoId: string
  ): Promise<PlaybackResponse["playback"]> {
    const cached =
      playbackInfoRef.current;

    if (
      cached &&
      cached.id === videoId
    ) {
      return cached;
    }

    const response =
      await fetch(
        `/api/play/${encodeURIComponent(videoId)}`
      );

    if (!response.ok) {
      throw new Error(
        `Playback API HTTP ${response.status}`
      );
    }

    const data = (await response.json()) as PlaybackResponse;

    if (!data.success) {
      throw new Error(
        "Playback Resolver returned an error"
      );
    }

    playbackInfoRef.current =
      data.playback;

    setPlaybackInfo(
      data.playback
    );

    return data.playback;
  }


  async function startPlayback(
    videoId: string,
    startSeconds = 0,
    knownPlayback?: PlaybackResponse["playback"]
  ) {
    if (activeSessionRef.current) {
      await stopActiveSession("seek");
    }

    setError(null);
    setPlayingId(videoId);

    const controller =
      new AbortController();

    const session:
      ActiveSession = {
        videoId,
        controller,
        audioContext:
          null,
        gainNode:
          null,
        task:
          Promise.resolve(),
        stopReason:
          null
      };

    /*
     * Create/resume the AudioContext immediately inside the user's
     * click gesture. This avoids browsers that reject audio after
     * the async /api/play request has consumed the user activation.
     */
    try {
      const AudioContextClass =
        (globalThis as any).AudioContext ??
        (globalThis as any).webkitAudioContext;

      if (
        typeof AudioContextClass !==
        "function"
      ) {
        throw new Error(
          "AudioContext ist nicht verfügbar"
        );
      }

      const audioContext =
        new AudioContextClass();

      await audioContext.resume();

      const gainNode =
        audioContext.createGain();

      gainNode.gain.value =
        volume;

      gainNode.connect(
        audioContext.destination
      );

      session.audioContext =
        audioContext;

      session.gainNode =
        gainNode;

      activeSessionRef.current =
        session;

    } catch (err) {
      setPlayingId(null);

      setError(
        err instanceof Error
          ? err.message
          : "Audio konnte nicht gestartet werden"
      );

      return;
    }

    let playback:
      PlaybackResponse["playback"];

    try {
      playback =
        knownPlayback ??
        await resolvePlayback(
          videoId
        );

      if (
        controller.signal.aborted
      ) {
        throw new DOMException(
          "Playback gestoppt",
          "AbortError"
        );
      }

      playbackInfoRef.current =
        playback;

      setPlaybackInfo(
        playback
      );

    } catch (err) {
      try {
        if (
          session.audioContext &&
          session.audioContext.state !==
            "closed"
        ) {
          await session.audioContext.close();
        }
      } catch {
        // Ignore cleanup.
      }

      if (
        activeSessionRef.current ===
        session
      ) {
        activeSessionRef.current =
          null;
      }

      setPlayingId(null);

      if (
        controller.signal.aborted ||
        isAbortError(err)
      ) {
        return;
      }

      const message =
        err instanceof Error
          ? err.message
          : "Playback resolver error";

      setError(message);
      return;
    }

    session.task =
      runSession(
        session,
        playback,
        startSeconds
      );

    await session.task;
  }


  async function handleStop() {
    await stopActiveSession("stop");
  }


  async function togglePause() {
    const session =
      activeSessionRef.current;

    if (
      !session ||
      !session.audioContext
    ) {
      return;
    }

    try {
      if (
        session.audioContext.state ===
        "running"
      ) {
        await session.audioContext.suspend();

        setStreamState(
          (previous) => ({
            ...previous,
            status:
              "paused",
            message:
              "Playback pausiert."
          })
        );

      } else if (
        session.audioContext.state ===
        "suspended"
      ) {
        await session.audioContext.resume();

        setStreamState(
          (previous) => ({
            ...previous,
            status:
              "playing",
            message:
              "Playback läuft weiter…"
          })
        );
      }

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Pause/Resume Fehler"
      );
    }
  }


  function handleVolume(
    nextVolume: number
  ) {
    const safeVolume =
      clamp(
        nextVolume,
        0,
        1
      );

    setVolume(
      safeVolume
    );

    const session =
      activeSessionRef.current;

    if (
      session?.gainNode &&
      session.audioContext
    ) {
      try {
        session.gainNode.gain.setValueAtTime(
          safeVolume,
          session.audioContext.currentTime
        );
      } catch {
        session.gainNode.gain.value =
          safeVolume;
      }
    }
  }


  async function seekTo(
    targetSeconds: number
  ) {
    const playback =
      playbackInfoRef.current;

    if (!playback) {
      return;
    }

    const maximum =
      playback.duration ??
      targetSeconds;

    const safeTarget =
      clamp(
        targetSeconds,
        0,
        Math.max(
          0,
          maximum - 0.1
        )
      );

    setSeekDraft(null);

    setStreamState(
      (previous) => ({
        ...previous,
        status:
          "seeking",
        message:
          `Springe zu ${formatTime(safeTarget)}…`,
        currentSeconds:
          safeTarget
      })
    );

    await stopActiveSession("seek");

    await startPlayback(
      playback.id,
      safeTarget,
      playback
    );
  }


  async function toggleFullscreen() {
    const element: any =
      playerShellRef.current;

    const documentAny: any =
      document;

    if (!element) {
      return;
    }

    try {
      if (
        document.fullscreenElement ||
        documentAny.webkitFullscreenElement
      ) {
        if (document.exitFullscreen) {
          await document.exitFullscreen();
        } else if (
          documentAny.webkitExitFullscreen
        ) {
          documentAny.webkitExitFullscreen();
        }

        return;
      }

      if (element.requestFullscreen) {
        await element.requestFullscreen({
          navigationUI: "hide"
        });
      } else if (
        element.webkitRequestFullscreen
      ) {
        element.webkitRequestFullscreen();
      }

    } catch (err) {
      setError(
        err instanceof Error
          ? err.message
          : "Fullscreen Fehler"
      );
    }
  }


  useEffect(
    () => {
      void loadQueue();
      void loadLibrary(true);

      const libraryTimer =
        window.setInterval(
          () => {
            void loadLibrary();
          },
          10_000
        );

      const handleFullscreenChange =
        () => {
          const documentAny: any =
            document;

          setIsFullscreen(
            Boolean(
              document.fullscreenElement ||
              documentAny.webkitFullscreenElement
            )
          );
        };

      document.addEventListener(
        "fullscreenchange",
        handleFullscreenChange
      );

      document.addEventListener(
        "webkitfullscreenchange" as any,
        handleFullscreenChange as any
      );

      return () => {
        window.clearInterval(
          libraryTimer
        );

        activeSessionRef.current?.controller.abort();

        document.removeEventListener(
          "fullscreenchange",
          handleFullscreenChange
        );

        document.removeEventListener(
          "webkitfullscreenchange" as any,
          handleFullscreenChange as any
        );
      };
    },
    []
  );


  const displaySeconds =
    seekDraft ??
    streamState.currentSeconds;

  const canSeek =
    playbackInfo?.duration !== null &&
    playbackInfo?.duration !== undefined &&
    playbackInfo.duration > 0;

  const canPause =
    streamState.status === "playing" ||
    streamState.status === "paused";

  const isPaused =
    streamState.status === "paused";

  const isBusy =
    streamState.status === "loading" ||
    streamState.status === "buffering" ||
    streamState.status === "seeking";

  const activeVideo =
    library?.videos.find(
      (video) =>
        video.id ===
        playingId
    ) ??
    queue.find(
      (video) =>
        video.id ===
        playingId
    ) ??
    null;

  const currentTitle =
    playbackInfo?.title ??
    activeVideo?.title ??
    "CabinTube";

  const currentChannel =
    activeVideo?.channel ??
    null;

  const loadingLabel =
    streamState.status === "seeking"
      ? "Springe zur gewünschten Position…"
      : streamState.status === "buffering"
        ? "Buffering…"
        : "Loading…";

  const statusLabel =
    streamState.status === "playing"
      ? "Wiedergabe"
      : streamState.status === "paused"
        ? "Pausiert"
        : streamState.status === "seeking"
          ? "Springe…"
          : streamState.status === "buffering"
            ? "Buffering…"
            : streamState.status === "loading"
              ? "Loading…"
              : streamState.status === "ready"
                ? "Beendet"
                : streamState.status === "stopped"
                  ? "Gestoppt"
                  : streamState.status === "error"
                    ? "Fehler"
                    : "Bereit";

  const showIdleOverlay =
    !playbackInfo &&
    streamState.status === "idle";

  const showFinishedOverlay =
    streamState.status === "ready";

  const showStoppedOverlay =
    streamState.status === "stopped";

  return (
    <main className="cabinPage">
      <header className="cabinTopbar">
        <div className="brandBlock">
          <div className="brandMark">
            C
          </div>

          <div className="brandText">
            <h1>
              CabinTube
            </h1>

            <span>
              Cabin Player
            </span>
          </div>
        </div>

        <div className="topbarActions">
          <span
            className={`statusPill status-${streamState.status}`}
          >
            {statusLabel}
          </span>

          <button
            className="iconButton"
            type="button"
            onClick={() => {
              void loadQueue();
              void syncLibrary();
            }}
            aria-label="Playlist aktualisieren"
            title="Playlist aktualisieren"
          >
            ↻
          </button>
        </div>
      </header>

      {error && (
        <div
          className="toastError"
          role="alert"
        >
          <span>
            {error}
          </span>

          <button
            type="button"
            onClick={() =>
              setError(null)
            }
            aria-label="Fehler schließen"
          >
            ×
          </button>
        </div>
      )}

      <section
        ref={playerShellRef}
        className={`cabinPlayerShell${isFullscreen ? " isFullscreen" : ""}`}
      >
        <div className="playerHeading">
          <div className="nowPlayingText">
            <span className="nowPlayingEyebrow">
              {playingId
                ? "NOW PLAYING"
                : "CABIN PLAYER"}
            </span>

            <h2>
              {currentTitle}
            </h2>

            {currentChannel && (
              <p>
                {currentChannel}
              </p>
            )}
          </div>

          <button
            className="playerTopButton"
            type="button"
            onClick={() =>
              void toggleFullscreen()
            }
            aria-label={
              isFullscreen
                ? "Vollbild verlassen"
                : "Vollbild öffnen"
            }
          >
            <span className="controlIcon">
              {isFullscreen
                ? "⤢"
                : "⛶"}
            </span>

            <span className="controlText">
              {isFullscreen
                ? "Fenster"
                : "Vollbild"}
            </span>
          </button>
        </div>

        <div className="videoStage">
          <canvas
            ref={canvasRef}
            width={1280}
            height={720}
            className="videoCanvas"
          />

          <CabinTubeLoadingOverlay
            visible={isBusy}
            label={loadingLabel}
          />

          {showIdleOverlay && (
            <div className="playerOverlay playerOverlayIdle">
              <div className="idlePlayIcon">
                ▶
              </div>

              <strong>
                Video aus der Queue auswählen
              </strong>

              <span>
                Tippe unten auf ein Video, um die Wiedergabe zu starten.
              </span>
            </div>
          )}

          {isPaused && (
            <div className="playerOverlay playerOverlayPaused">
              <div className="pausedBadge">
                ❚❚
              </div>
            </div>
          )}

          {showFinishedOverlay && (
            <div className="playerOverlay playerOverlayEnd">
              <strong>
                Wiedergabe beendet
              </strong>

              {playbackInfo && (
                <button
                  className="overlayActionButton"
                  type="button"
                  onClick={() =>
                    void startPlayback(
                      playbackInfo.id,
                      0,
                      playbackInfo
                    )
                  }
                >
                  ▶ Nochmal abspielen
                </button>
              )}
            </div>
          )}

          {showStoppedOverlay && (
            <div className="playerOverlay playerOverlayEnd">
              <strong>
                Wiedergabe gestoppt
              </strong>
            </div>
          )}
        </div>

        <div className="playerControls">
          <div className="timelineRow">
            <span className="timeLabel">
              {formatTime(displaySeconds)}
            </span>

            <input
              className="timelineSlider"
              type="range"
              min={0}
              max={playbackInfo?.duration ?? 0}
              step={0.1}
              value={canSeek ? displaySeconds : 0}
              disabled={!canSeek || isBusy}
              onChange={(event) => {
                setSeekDraft(
                  Number(
                    event.currentTarget.value
                  )
                );
              }}
              onPointerUp={(event) => {
                const target =
                  Number(
                    event.currentTarget.value
                  );

                void seekTo(target);
              }}
              onKeyUp={(event) => {
                if (
                  event.key === "ArrowLeft" ||
                  event.key === "ArrowRight" ||
                  event.key === "Home" ||
                  event.key === "End"
                ) {
                  void seekTo(
                    Number(
                      event.currentTarget.value
                    )
                  );
                }
              }}
              aria-label="Wiedergabeposition"
            />

            <span className="timeLabel">
              {playbackInfo?.duration !== null &&
              playbackInfo?.duration !== undefined
                ? formatTime(playbackInfo.duration)
                : "--:--"}
            </span>
          </div>

          <div className="controlRow">
            <button
              className="primaryControlButton"
              type="button"
              disabled={!canPause}
              onClick={() =>
                void togglePause()
              }
            >
              <span className="primaryControlIcon">
                {isPaused
                  ? "▶"
                  : "❚❚"}
              </span>

              <span>
                {isPaused
                  ? "Weiter"
                  : "Pause"}
              </span>
            </button>

            <div className="volumeControl">
              <span className="volumeIcon">
                {volume <= 0.01
                  ? "🔇"
                  : volume < 0.5
                    ? "🔉"
                    : "🔊"}
              </span>

              <input
                className="volumeSlider"
                type="range"
                min={0}
                max={1}
                step={0.01}
                value={volume}
                onChange={(event) =>
                  handleVolume(
                    Number(
                      event.currentTarget.value
                    )
                  )
                }
                aria-label="Lautstärke"
              />

              <span className="volumeValue">
                {Math.round(volume * 100)}%
              </span>
            </div>

            <button
              className="secondaryControlButton"
              type="button"
              onClick={() =>
                void toggleFullscreen()
              }
            >
              <span className="controlIcon">
                {isFullscreen
                  ? "⤢"
                  : "⛶"}
              </span>

              <span className="controlText">
                {isFullscreen
                  ? "Fenster"
                  : "Vollbild"}
              </span>
            </button>

            <button
              className="stopControlButton"
              type="button"
              disabled={!playingId}
              onClick={() =>
                void handleStop()
              }
            >
              <span className="controlIcon">
                ■
              </span>

              <span className="controlText">
                Stop
              </span>
            </button>
          </div>
        </div>
      </section>

      <section className="queueSection">
        <div className="queueHeader">
          <div>
            <span className="queueEyebrow">
              LOKAL AUF DEM SERVER
            </span>

            <h2>
              Downloaded Videos
            </h2>
          </div>

          <div className="queueCount">
            {library?.counts.downloaded ?? 0}
          </div>
        </div>

        {libraryLoading && !library && (
          <div className="queueState">
            <div className="loadingSpinner small" />
            Library wird geladen…
          </div>
        )}

        {!libraryLoading &&
        library &&
        library.downloaded.length === 0 && (
          <div className="queueState">
            <strong>
              Noch keine lokalen Videos
            </strong>

            <span>
              Die neuesten {library.autoCacheCount} Playlist-Videos werden automatisch geladen.
            </span>
          </div>
        )}

        <div className="queueGrid">
          {library?.downloaded.map(
            (video) => {
              const isCurrent =
                playingId ===
                video.id;

              return (
                <button
                  className={`queueCard${isCurrent ? " isCurrent" : ""}`}
                  key={video.id}
                  type="button"
                  onClick={() =>
                    void startPlayback(
                      video.id,
                      0
                    )
                  }
                  disabled={
                    isBusy &&
                    isCurrent
                  }
                >
                  <div className="queueThumb">
                    {video.thumbnail ? (
                      <img
                        src={video.thumbnail}
                        alt=""
                        loading="lazy"
                      />
                    ) : (
                      <div className="queueThumbFallback">
                        ▶
                      </div>
                    )}

                    <div className="queueThumbShade" />

                    <div className="queuePlayBadge">
                      {isCurrent
                        ? "❚❚"
                        : "▶"}
                    </div>

                    <span className="libraryStatusBadge downloaded">
                      💾 Lokal
                    </span>

                    {video.durationText && (
                      <span className="queueDuration">
                        {video.durationText}
                      </span>
                    )}

                    <span
                      className="queueDeleteButton"
                      role="button"
                      title="Lokale Kopie löschen"
                      onClick={(event) => {
                        event.stopPropagation();
                        void removeLocalVideo(
                          video.id
                        );
                      }}
                    >
                      🗑
                    </span>
                  </div>

                  <div className="queueCardBody">
                    <h3>
                      {video.title}
                    </h3>

                    <p>
                      {video.channel ??
                        "YouTube"}
                    </p>

                    <div className="libraryMeta">
                      {video.autoCache && (
                        <span>
                          Auto Cache
                        </span>
                      )}

                      {video.manualDownload && (
                        <span>
                          Manuell
                        </span>
                      )}
                    </div>
                  </div>
                </button>
              );
            }
          )}
        </div>
      </section>

      <section className="queueSection cloudSection">
        <div className="queueHeader">
          <div>
            <span className="queueEyebrow">
              YOUTUBE PLAYLIST
            </span>

            <h2>
              Cloud Videos
            </h2>

            <p className="sectionSubline">
              Alle Videos aus der Playlist · Sync alle {Math.round((library?.syncIntervalMs ?? 60000) / 1000)} Sekunden
            </p>
          </div>

          <div className="queueCount">
            {library?.counts.cloud ?? 0}
          </div>
        </div>

        {library &&
        library.cloud.length === 0 && (
          <div className="queueState">
            <strong>
              Alles lokal
            </strong>

            <span>
              Aktuell gibt es keine reinen Cloud-Videos.
            </span>
          </div>
        )}

        <div className="queueGrid">
          {library?.cloud.map(
            (video) => {
              const waiting =
                pendingPlayId ===
                video.id;

              const downloading =
                video.status ===
                "downloading" ||
                waiting;

              return (
                <button
                  className={`queueCard cloudCard${downloading ? " isDownloading" : ""}${video.status === "error" ? " hasError" : ""}`}
                  key={video.id}
                  type="button"
                  disabled={
                    pendingPlayId !==
                      null &&
                    pendingPlayId !==
                      video.id
                  }
                  onClick={() =>
                    void downloadAndPlay(
                      video.id
                    )
                  }
                >
                  <div className="queueThumb">
                    {video.thumbnail ? (
                      <img
                        src={video.thumbnail}
                        alt=""
                        loading="lazy"
                      />
                    ) : (
                      <div className="queueThumbFallback">
                        ☁️
                      </div>
                    )}

                    <div className="queueThumbShade" />

                    <div className="queuePlayBadge cloudPlayBadge">
                      {downloading
                        ? "…"
                        : video.status ===
                            "error"
                          ? "↻"
                          : "⬇"}
                    </div>

                    <span
                      className={`libraryStatusBadge ${video.status}`}
                    >
                      {downloading
                        ? "Downloading…"
                        : video.status ===
                            "error"
                          ? "Fehler · erneut"
                          : "☁️ Cloud"}
                    </span>

                    {video.durationText && (
                      <span className="queueDuration">
                        {video.durationText}
                      </span>
                    )}
                  </div>

                  <div className="queueCardBody">
                    <h3>
                      {video.title}
                    </h3>

                    <p>
                      {video.channel ??
                        "YouTube"}
                    </p>

                    {video.downloadError &&
                    video.status ===
                      "error" && (
                      <div className="downloadErrorText">
                        {video.downloadError}
                      </div>
                    )}
                  </div>
                </button>
              );
            }
          )}
        </div>
      </section>

      <footer className="cabinFooter">
        CabinTube
        <span>
          v{CABINTUBE_PLAYER_VERSION}
        </span>
      </footer>
    </main>
  );
}


const rootElement =
  document.getElementById(
    "root"
  );


if (!rootElement) {
  throw new Error(
    "Root element not found"
  );
}


createRoot(rootElement).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
