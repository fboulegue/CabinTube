import Fastify from "fastify";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import { createReadStream } from "node:fs";
import path from "node:path";
import { Readable } from "node:stream";

const execFileAsync = promisify(execFile);

const PORT = Number(process.env.PORT ?? 8787);
const DATA_DIR = process.env.DATA_DIR ?? "/data";
const QUEUE_FILE = path.join(DATA_DIR, "queue.json");
const LIBRARY_FILE = path.join(DATA_DIR, "library.json");
const VIDEO_DIR = path.join(DATA_DIR, "videos");

const PLAYLIST_ID =
  (process.env.PLAYLIST_ID ?? "").trim();

const PLAYLIST_URL = PLAYLIST_ID
  ? `https://www.youtube.com/playlist?list=${PLAYLIST_ID}`
  : "";

const PLAYLIST_SYNC_MS =
  Math.max(
    15_000,
    Number(
      process.env.PLAYLIST_SYNC_MS ??
      60_000
    )
  );

const AUTO_CACHE_COUNT =
  Math.max(
    0,
    Number(
      process.env.AUTO_CACHE_COUNT ??
      5
    )
  );

const PLAYBACK_CACHE_TTL_MS = 30 * 60 * 1000;

const app = Fastify({
  logger: true
});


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


type LibraryVideoStatus =
  | "cloud"
  | "downloading"
  | "downloaded"
  | "error";


type LibraryVideoSource =
  | "playlist"
  | "shortcut";


type LibraryVideo = QueueEntry & {
  source: LibraryVideoSource;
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


type LibraryData = {
  playlistId: string;
  playlistUrl: string;
  lastSyncedAt: string | null;
  videos: LibraryVideo[];
};


type PlaylistMetadata = {
  entries?: YtDlpMetadata[];
};


type DownloadKind =
  | "auto"
  | "manual";


type YtDlpMetadata = {
  id?: string;
  webpage_url?: string;
  title?: string;
  channel?: string;
  uploader?: string;
  duration?: number;
  duration_string?: string;
  thumbnail?: string;
  playlist_index?: number;
  url?: string;

  thumbnails?: Array<{
    url?: string;
    width?: number;
    height?: number;
  }>;
};


type YtDlpFormat = {
  format_id?: string;
  url?: string;
  ext?: string;
  vcodec?: string;
  acodec?: string;
  width?: number;
  height?: number;
  fps?: number;
  tbr?: number;
  abr?: number;
  filesize?: number;
  filesize_approx?: number;
  http_headers?: Record<string, string>;
};


type YtDlpPlayMetadata = YtDlpMetadata & {
  requested_formats?: YtDlpFormat[];
  formats?: YtDlpFormat[];
};


type PlaybackMedia = {
  formatId: string;
  sourceUrl: string;
  ext: string | null;
  codec: string | null;
  bitrate: number | null;
  filesize: number | null;
  headers: Record<string, string>;
};


type PlaybackVideo = PlaybackMedia & {
  width: number | null;
  height: number | null;
  fps: number | null;
};


type PlaybackInfo = {
  id: string;
  title: string;
  duration: number | null;
  video: PlaybackVideo;
  audio: PlaybackMedia;
};


const playbackCache = new Map<
  string,
  {
    expiresAt: number;
    playback: PlaybackInfo;
  }
>();


let playlistSyncInProgress = false;
let autoMaintenanceInProgress = false;

const downloadTasks =
  new Map<
    string,
    Promise<void>
  >();

let downloadChain:
  Promise<void> =
    Promise.resolve();

let libraryMutationChain:
  Promise<void> =
    Promise.resolve();


async function withLibraryLock<T>(
  callback: (
    library: LibraryData
  ) => Promise<T> | T
): Promise<T> {
  let release!: () => void;

  const previous =
    libraryMutationChain;

  libraryMutationChain =
    new Promise<void>(
      (resolve) => {
        release = resolve;
      }
    );

  await previous;

  try {
    const library =
      await loadLibrary();

    const result =
      await callback(library);

    await saveLibrary(library);

    return result;

  } finally {
    release();
  }
}


function validateYouTubeUrl(input: string): URL {
  let url: URL;

  try {
    url = new URL(input);
  } catch {
    throw new Error("Invalid URL");
  }

  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new Error("Only HTTP/HTTPS URLs are allowed");
  }

  const hostname = url.hostname.toLowerCase();

  const allowed =
    hostname === "youtube.com" ||
    hostname.endsWith(".youtube.com") ||
    hostname === "youtu.be";

  if (!allowed) {
    throw new Error("Only YouTube URLs are supported right now");
  }

  return url;
}


function validateVideoId(videoId: string): string {
  if (!/^[A-Za-z0-9_-]{11}$/.test(videoId)) {
    throw new Error("Invalid YouTube video ID");
  }

  return videoId;
}


async function loadQueue(): Promise<QueueEntry[]> {
  try {
    const data = await readFile(QUEUE_FILE, "utf8");
    return JSON.parse(data) as QueueEntry[];
  } catch {
    return [];
  }
}


async function saveQueue(queue: QueueEntry[]): Promise<void> {
  await mkdir(DATA_DIR, {
    recursive: true
  });

  const temporaryFile = `${QUEUE_FILE}.tmp`;

  await writeFile(
    temporaryFile,
    JSON.stringify(queue, null, 2),
    "utf8"
  );

  await rename(
    temporaryFile,
    QUEUE_FILE
  );
}


function emptyLibrary(): LibraryData {
  return {
    playlistId:
      PLAYLIST_ID,
    playlistUrl:
      PLAYLIST_URL,
    lastSyncedAt:
      null,
    videos:
      []
  };
}


async function loadLibrary(): Promise<LibraryData> {
  try {
    const data =
      await readFile(
        LIBRARY_FILE,
        "utf8"
      );

    const parsed =
      JSON.parse(data) as LibraryData;

    return {
      playlistId:
        parsed.playlistId ??
        PLAYLIST_ID,
      playlistUrl:
        parsed.playlistUrl ??
        PLAYLIST_URL,
      lastSyncedAt:
        parsed.lastSyncedAt ??
        null,
      videos:
        Array.isArray(parsed.videos)
          ? parsed.videos
          : []
    };

  } catch {
    return emptyLibrary();
  }
}


async function saveLibrary(
  library: LibraryData
): Promise<void> {
  await mkdir(
    DATA_DIR,
    {
      recursive: true
    }
  );

  const temporaryFile =
    `${LIBRARY_FILE}.tmp`;

  await writeFile(
    temporaryFile,
    JSON.stringify(
      library,
      null,
      2
    ),
    "utf8"
  );

  await rename(
    temporaryFile,
    LIBRARY_FILE
  );
}


function libraryFilePath(
  relativePath: string
): string {
  const resolved =
    path.resolve(
      DATA_DIR,
      relativePath
    );

  const dataRoot =
    path.resolve(DATA_DIR) +
    path.sep;

  if (
    resolved !== path.resolve(DATA_DIR) &&
    !resolved.startsWith(dataRoot)
  ) {
    throw new Error(
      "Invalid local media path"
    );
  }

  return resolved;
}


async function fileExists(
  filePath: string
): Promise<boolean> {
  try {
    await stat(filePath);
    return true;
  } catch {
    return false;
  }
}


async function resolveYouTube(
  inputUrl: string
): Promise<QueueEntry> {
  const url = validateYouTubeUrl(inputUrl);

  const args = [
    "--no-playlist",
    "--skip-download",
    "--dump-single-json",
    "--js-runtimes",
    "node",
    url.toString()
  ];

  app.log.info(
    {
      url: url.toString()
    },
    "Resolving YouTube URL"
  );

  const { stdout, stderr } = await execFileAsync(
    "yt-dlp",
    args,
    {
      maxBuffer: 25 * 1024 * 1024,
      timeout: 60_000
    }
  );

  if (stderr.trim()) {
    app.log.warn(
      {
        stderr
      },
      "yt-dlp stderr"
    );
  }

  const metadata = JSON.parse(stdout) as YtDlpMetadata;

  if (!metadata.id) {
    throw new Error("yt-dlp did not return a video ID");
  }

  let thumbnail = metadata.thumbnail ?? null;

  if (!thumbnail && metadata.thumbnails?.length) {
    thumbnail =
      metadata.thumbnails[
        metadata.thumbnails.length - 1
      ]?.url ?? null;
  }

  return {
    id: metadata.id,
    url: metadata.webpage_url ?? url.toString(),
    title: metadata.title ?? "Untitled",
    channel: metadata.channel ?? metadata.uploader ?? null,
    duration: metadata.duration ?? null,
    durationText: metadata.duration_string ?? null,
    thumbnail,
    addedAt: new Date().toISOString()
  };
}


function chooseThumbnail(
  metadata: YtDlpMetadata
): string | null {
  if (metadata.thumbnail) {
    return metadata.thumbnail;
  }

  if (metadata.thumbnails?.length) {
    return (
      metadata.thumbnails[
        metadata.thumbnails.length - 1
      ]?.url ??
      null
    );
  }

  if (metadata.id) {
    return (
      `https://i.ytimg.com/vi/${metadata.id}/hqdefault.jpg`
    );
  }

  return null;
}


async function resolvePlaylistEntries():
  Promise<LibraryVideo[]> {
  const args = [
    "--flat-playlist",
    "--skip-download",
    "--dump-single-json",
    "--js-runtimes",
    "node",
    PLAYLIST_URL
  ];

  app.log.info(
    {
      playlistId:
        PLAYLIST_ID
    },
    "Synchronizing YouTube playlist"
  );

  const {
    stdout,
    stderr
  } =
    await execFileAsync(
      "yt-dlp",
      args,
      {
        maxBuffer:
          50 * 1024 * 1024,
        timeout:
          120_000
      }
    );

  if (stderr.trim()) {
    app.log.warn(
      {
        stderr
      },
      "yt-dlp playlist stderr"
    );
  }

  const metadata =
    JSON.parse(
      stdout
    ) as PlaylistMetadata;

  const entries =
    metadata.entries ??
    [];

  const now =
    new Date().toISOString();

  const videos:
    LibraryVideo[] =
    [];

  for (
    let index = 0;
    index < entries.length;
    index++
  ) {
    const entry =
      entries[index];

    if (
      !entry.id ||
      !/^[A-Za-z0-9_-]{11}$/.test(
        entry.id
      )
    ) {
      continue;
    }

    videos.push({
      id:
        entry.id,
      url:
        entry.webpage_url ??
        `https://www.youtube.com/watch?v=${entry.id}`,
      title:
        entry.title ??
        "Untitled",
      channel:
        entry.channel ??
        entry.uploader ??
        null,
      duration:
        entry.duration ??
        null,
      durationText:
        entry.duration_string ??
        null,
      thumbnail:
        chooseThumbnail(entry),
      addedAt:
        now,

      source:
        "playlist",
      playlistIndex:
        typeof entry.playlist_index ===
        "number"
          ? entry.playlist_index
          : index + 1,

      status:
        "cloud",
      autoCache:
        false,
      manualDownload:
        false,

      localVideoFile:
        null,
      localAudioFile:
        null,
      downloadError:
        null,

      discoveredAt:
        now,
      updatedAt:
        now
    });
  }

  return videos;
}


async function syncPlaylistLibrary():
  Promise<void> {
  if (!PLAYLIST_ID) {
    app.log.info("PLAYLIST_ID not configured; skipping playlist sync");
    return;
  }

  if (playlistSyncInProgress) {
    return;
  }

  playlistSyncInProgress =
    true;

  try {
    const playlistVideos =
      await resolvePlaylistEntries();

    const automaticIds =
      new Set(
        (
          AUTO_CACHE_COUNT > 0
            ? playlistVideos.slice(
                -AUTO_CACHE_COUNT
              )
            : []
        )
          .map(
            (video) =>
              video.id
          )
      );

    await withLibraryLock(
      async (library) => {
        const now =
          new Date().toISOString();

        const existingById =
          new Map(
            library.videos.map(
              (video) => [
                video.id,
                video
              ] as const
            )
          );

        const playlistIds =
          new Set(
            playlistVideos.map(
              (video) =>
                video.id
            )
          );

        const merged:
          LibraryVideo[] =
          playlistVideos.map(
            (incoming) => {
              const existing =
                existingById.get(
                  incoming.id
                );

              if (!existing) {
                return {
                  ...incoming,
                  autoCache:
                    automaticIds.has(
                      incoming.id
                    )
                };
              }

              return {
                ...existing,
                url:
                  incoming.url,
                title:
                  incoming.title,
                channel:
                  incoming.channel,
                duration:
                  incoming.duration,
                durationText:
                  incoming.durationText,
                thumbnail:
                  incoming.thumbnail ??
                  existing.thumbnail,
                source:
                  "playlist",
                playlistIndex:
                  incoming.playlistIndex,
                autoCache:
                  automaticIds.has(
                    incoming.id
                  ),
                discoveredAt:
                  existing.discoveredAt ??
                  incoming.discoveredAt,
                updatedAt:
                  now
              };
            }
          );

        /*
         * Keep shortcut-added videos that are not part of the
         * monitored playlist.
         */
        for (
          const existing
          of library.videos
        ) {
          if (
            !playlistIds.has(
              existing.id
            ) &&
            existing.source ===
              "shortcut"
          ) {
            merged.push({
              ...existing,
              playlistIndex:
                null,
              autoCache:
                false
            });
          }
        }

        library.playlistId =
          PLAYLIST_ID;

        library.playlistUrl =
          PLAYLIST_URL;

        library.lastSyncedAt =
          now;

        library.videos =
          merged;
      }
    );

    void maintainAutoCache();

  } catch (error) {
    app.log.error(
      error,
      "Playlist synchronization failed"
    );

  } finally {
    playlistSyncInProgress =
      false;
  }
}


async function upsertShortcutVideo(
  video: QueueEntry
): Promise<void> {
  await withLibraryLock(
    async (library) => {
      const now =
        new Date().toISOString();

      const existing =
        library.videos.find(
          (entry) =>
            entry.id ===
            video.id
        );

      if (existing) {
        existing.url =
          video.url;
        existing.title =
          video.title;
        existing.channel =
          video.channel;
        existing.duration =
          video.duration;
        existing.durationText =
          video.durationText;
        existing.thumbnail =
          video.thumbnail ??
          existing.thumbnail;
        existing.manualDownload =
          true;
        existing.updatedAt =
          now;
        return;
      }

      library.videos.unshift({
        ...video,
        source:
          "shortcut",
        playlistIndex:
          null,
        status:
          "cloud",
        autoCache:
          false,
        manualDownload:
          true,
        localVideoFile:
          null,
        localAudioFile:
          null,
        downloadError:
          null,
        discoveredAt:
          now,
        updatedAt:
          now
      });
    }
  );
}


async function performDownload(
  videoId: string,
  kind: DownloadKind
): Promise<void> {
  const validVideoId =
    validateVideoId(videoId);

  const snapshot =
    await withLibraryLock(
      async (library) => {
        const video =
          library.videos.find(
            (entry) =>
              entry.id ===
              validVideoId
          );

        if (!video) {
          throw new Error(
            "Video not found in library"
          );
        }

        if (kind === "manual") {
          video.manualDownload =
            true;
        }

        video.status =
          "downloading";
        video.downloadError =
          null;
        video.updatedAt =
          new Date().toISOString();

        return {
          ...video
        };
      }
    );

  await mkdir(
    VIDEO_DIR,
    {
      recursive: true
    }
  );

  const videoRelative =
    path.join(
      "videos",
      `${validVideoId}.video.mp4`
    );

  const audioRelative =
    path.join(
      "videos",
      `${validVideoId}.audio.m4a`
    );

  const videoPath =
    libraryFilePath(
      videoRelative
    );

  const audioPath =
    libraryFilePath(
      audioRelative
    );

  const youtubeUrl =
    snapshot.url ||
    `https://www.youtube.com/watch?v=${validVideoId}`;

  try {
    await rm(
      videoPath,
      {
        force: true
      }
    );

    await rm(
      audioPath,
      {
        force: true
      }
    );

    const commonArgs = [
      "--no-playlist",
      "--js-runtimes",
      "node",
      "--no-progress"
    ];

    await execFileAsync(
      "yt-dlp",
      [
        ...commonArgs,
        "-f",
        "bv[height<=720][ext=mp4][vcodec^=avc1]",
        "-o",
        videoPath,
        youtubeUrl
      ],
      {
        maxBuffer:
          10 * 1024 * 1024,
        timeout:
          30 * 60 * 1000
      }
    );

    await execFileAsync(
      "yt-dlp",
      [
        ...commonArgs,
        "-f",
        "ba[ext=m4a]",
        "-o",
        audioPath,
        youtubeUrl
      ],
      {
        maxBuffer:
          10 * 1024 * 1024,
        timeout:
          30 * 60 * 1000
      }
    );

    const [
      videoStats,
      audioStats
    ] =
      await Promise.all([
        stat(videoPath),
        stat(audioPath)
      ]);

    if (
      videoStats.size <= 0 ||
      audioStats.size <= 0
    ) {
      throw new Error(
        "Downloaded media file is empty"
      );
    }

    await withLibraryLock(
      async (library) => {
        const video =
          library.videos.find(
            (entry) =>
              entry.id ===
              validVideoId
          );

        if (!video) {
          return;
        }

        video.status =
          "downloaded";

        video.localVideoFile =
          videoRelative;

        video.localAudioFile =
          audioRelative;

        video.downloadError =
          null;

        if (kind === "manual") {
          video.manualDownload =
            true;
        }

        video.updatedAt =
          new Date().toISOString();
      }
    );

    playbackCache.delete(
      validVideoId
    );

    app.log.info(
      {
        videoId:
          validVideoId,
        kind,
        videoBytes:
          videoStats.size,
        audioBytes:
          audioStats.size
      },
      "Video downloaded to local library"
    );

  } catch (error) {
    const message =
      error instanceof Error
        ? error.message
        : "Download failed";

    await withLibraryLock(
      async (library) => {
        const video =
          library.videos.find(
            (entry) =>
              entry.id ===
              validVideoId
          );

        if (!video) {
          return;
        }

        video.status =
          "error";

        video.localVideoFile =
          null;

        video.localAudioFile =
          null;

        video.downloadError =
          message;

        video.updatedAt =
          new Date().toISOString();
      }
    );

    await Promise.all([
      rm(
        videoPath,
        {
          force: true
        }
      ),
      rm(
        audioPath,
        {
          force: true
        }
      )
    ]);

    app.log.error(
      {
        videoId:
          validVideoId,
        error:
          message
      },
      "Local media download failed"
    );

    throw error;
  }
}


async function requestDownload(
  videoId: string,
  kind: DownloadKind
): Promise<void> {
  const validVideoId =
    validateVideoId(videoId);

  const existingTask =
    downloadTasks.get(
      validVideoId
    );

  if (existingTask) {
    if (kind === "manual") {
      await withLibraryLock(
        async (library) => {
          const video =
            library.videos.find(
              (entry) =>
                entry.id ===
                validVideoId
            );

          if (video) {
            video.manualDownload =
              true;
          }
        }
      );
    }

    return;
  }

  const library =
    await loadLibrary();

  const current =
    library.videos.find(
      (entry) =>
        entry.id ===
        validVideoId
    );

  if (!current) {
    throw new Error(
      "Video not found in library"
    );
  }

  if (
    current.status ===
      "downloaded" &&
    current.localVideoFile &&
    current.localAudioFile &&
    await fileExists(
      libraryFilePath(
        current.localVideoFile
      )
    ) &&
    await fileExists(
      libraryFilePath(
        current.localAudioFile
      )
    )
  ) {
    if (
      kind === "manual" &&
      !current.manualDownload
    ) {
      await withLibraryLock(
        async (lockedLibrary) => {
          const video =
            lockedLibrary.videos.find(
              (entry) =>
                entry.id ===
                validVideoId
            );

          if (video) {
            video.manualDownload =
              true;
          }
        }
      );
    }

    return;
  }

  const task =
    downloadChain
      .then(
        () =>
          performDownload(
            validVideoId,
            kind
          )
      )
      .finally(
        () => {
          downloadTasks.delete(
            validVideoId
          );
        }
      );

  downloadTasks.set(
    validVideoId,
    task
  );

  downloadChain =
    task.catch(
      () => {
        // Keep the serial worker alive after a failed download.
      }
    );
}


async function removeLocalDownload(
  videoId: string
): Promise<void> {
  const validVideoId =
    validateVideoId(videoId);

  if (
    downloadTasks.has(
      validVideoId
    )
  ) {
    throw new Error(
      "Video is currently downloading"
    );
  }

  const library =
    await loadLibrary();

  const video =
    library.videos.find(
      (entry) =>
        entry.id ===
        validVideoId
    );

  if (!video) {
    throw new Error(
      "Video not found in library"
    );
  }

  const files =
    [
      video.localVideoFile,
      video.localAudioFile
    ]
      .filter(
        (value):
          value is string =>
          !!value
      )
      .map(
        (relativePath) =>
          libraryFilePath(
            relativePath
          )
      );

  await Promise.all(
    files.map(
      (filePath) =>
        rm(
          filePath,
          {
            force: true
          }
        )
    )
  );

  await withLibraryLock(
    async (lockedLibrary) => {
      const lockedVideo =
        lockedLibrary.videos.find(
          (entry) =>
            entry.id ===
            validVideoId
        );

      if (!lockedVideo) {
        return;
      }

      lockedVideo.status =
        "cloud";

      lockedVideo.localVideoFile =
        null;

      lockedVideo.localAudioFile =
        null;

      lockedVideo.manualDownload =
        false;

      lockedVideo.downloadError =
        null;

      lockedVideo.updatedAt =
        new Date().toISOString();
    }
  );

  playbackCache.delete(
    validVideoId
  );
}


async function maintainAutoCache():
  Promise<void> {
  if (autoMaintenanceInProgress) {
    return;
  }

  autoMaintenanceInProgress =
    true;

  try {
    const initial =
      await loadLibrary();

    const prune =
      initial.videos.filter(
        (video) =>
          video.status ===
            "downloaded" &&
          !video.autoCache &&
          !video.manualDownload
      );

    for (
      const video
      of prune
    ) {
      try {
        await removeLocalDownload(
          video.id
        );
      } catch (error) {
        app.log.warn(
          {
            videoId:
              video.id,
            error
          },
          "Could not prune old auto-cache video"
        );
      }
    }

    const refreshed =
      await loadLibrary();

    const automatic =
      refreshed.videos.filter(
        (video) =>
          video.autoCache
      );

    for (
      const video
      of automatic
    ) {
      try {
        await requestDownload(
          video.id,
          "auto"
        );
      } catch (error) {
        app.log.warn(
          {
            videoId:
              video.id,
            error
          },
          "Could not schedule auto-cache download"
        );
      }
    }

  } finally {
    autoMaintenanceInProgress =
      false;
  }
}


async function getLocalPlayback(
  videoId: string
): Promise<PlaybackInfo | null> {
  const validVideoId =
    validateVideoId(videoId);

  const library =
    await loadLibrary();

  const video =
    library.videos.find(
      (entry) =>
        entry.id ===
        validVideoId
    );

  if (
    !video ||
    video.status !==
      "downloaded" ||
    !video.localVideoFile ||
    !video.localAudioFile
  ) {
    return null;
  }

  const videoPath =
    libraryFilePath(
      video.localVideoFile
    );

  const audioPath =
    libraryFilePath(
      video.localAudioFile
    );

  if (
    !await fileExists(
      videoPath
    ) ||
    !await fileExists(
      audioPath
    )
  ) {
    return null;
  }

  const [
    videoStats,
    audioStats
  ] =
    await Promise.all([
      stat(videoPath),
      stat(audioPath)
    ]);

  return {
    id:
      video.id,
    title:
      video.title,
    duration:
      video.duration,

    video: {
      formatId:
        "local-mp4",
      sourceUrl:
        videoPath,
      ext:
        "mp4",
      codec:
        "avc1",
      width:
        null,
      height:
        null,
      fps:
        null,
      bitrate:
        null,
      filesize:
        videoStats.size,
      headers:
        {}
    },

    audio: {
      formatId:
        "local-m4a",
      sourceUrl:
        audioPath,
      ext:
        "m4a",
      codec:
        "mp4a",
      bitrate:
        null,
      filesize:
        audioStats.size,
      headers:
        {}
    }
  };
}


async function resolvePlayback(
  inputVideoId: string
): Promise<PlaybackInfo> {
  const videoId = validateVideoId(inputVideoId);

  const youtubeUrl =
    `https://www.youtube.com/watch?v=${videoId}`;

  const formatSelector =
    "bv[height<=720][ext=mp4][vcodec^=avc1]+ba[ext=m4a]/" +
    "bv[height<=720]+ba";

  const args = [
    "--no-playlist",
    "--skip-download",
    "--dump-single-json",
    "--js-runtimes",
    "node",
    "-f",
    formatSelector,
    youtubeUrl
  ];

  app.log.info(
    {
      videoId,
      formatSelector
    },
    "Resolving playback streams"
  );

  const { stdout, stderr } = await execFileAsync(
    "yt-dlp",
    args,
    {
      maxBuffer: 50 * 1024 * 1024,
      timeout: 60_000
    }
  );

  if (stderr.trim()) {
    app.log.warn(
      {
        stderr
      },
      "yt-dlp playback stderr"
    );
  }

  const metadata =
    JSON.parse(stdout) as YtDlpPlayMetadata;

  const selected = metadata.requested_formats;

  if (!selected || selected.length < 2) {
    throw new Error(
      "yt-dlp did not return separate audio/video streams"
    );
  }

  const video = selected.find(
    (format) =>
      !!format.vcodec &&
      format.vcodec !== "none" &&
      (!format.acodec || format.acodec === "none")
  );

  const audio = selected.find(
    (format) =>
      !!format.acodec &&
      format.acodec !== "none" &&
      (!format.vcodec || format.vcodec === "none")
  );

  if (!video?.url) {
    throw new Error(
      "No usable video stream returned"
    );
  }

  if (!audio?.url) {
    throw new Error(
      "No usable audio stream returned"
    );
  }

  return {
    id: metadata.id ?? videoId,
    title: metadata.title ?? "Unknown",
    duration: metadata.duration ?? null,

    video: {
      formatId: video.format_id ?? "unknown",
      sourceUrl: video.url,
      ext: video.ext ?? null,
      codec: video.vcodec ?? null,
      width: video.width ?? null,
      height: video.height ?? null,
      fps: video.fps ?? null,
      bitrate: video.tbr ?? null,
      filesize:
        video.filesize ??
        video.filesize_approx ??
        null,
      headers: video.http_headers ?? {}
    },

    audio: {
      formatId: audio.format_id ?? "unknown",
      sourceUrl: audio.url,
      ext: audio.ext ?? null,
      codec: audio.acodec ?? null,
      bitrate:
        audio.abr ??
        audio.tbr ??
        null,
      filesize:
        audio.filesize ??
        audio.filesize_approx ??
        null,
      headers: audio.http_headers ?? {}
    }
  };
}


async function getCachedPlayback(
  videoId: string
): Promise<PlaybackInfo> {
  const validVideoId =
    validateVideoId(videoId);

  const cached =
    playbackCache.get(validVideoId);

  if (
    cached &&
    cached.expiresAt > Date.now()
  ) {
    return cached.playback;
  }

  const playback =
    await resolvePlayback(validVideoId);

  playbackCache.set(
    validVideoId,
    {
      playback,
      expiresAt:
        Date.now() +
        PLAYBACK_CACHE_TTL_MS
    }
  );

  return playback;
}


function buildUpstreamHeaders(
  sourceHeaders: Record<string, string>,
  range?: string
): Record<string, string> {
  const headers:
    Record<string, string> = {};

  const userAgent =
    sourceHeaders["User-Agent"] ??
    sourceHeaders["user-agent"];

  const accept =
    sourceHeaders["Accept"] ??
    sourceHeaders["accept"];

  const acceptLanguage =
    sourceHeaders["Accept-Language"] ??
    sourceHeaders["accept-language"];

  if (userAgent) {
    headers["User-Agent"] =
      userAgent;
  }

  if (accept) {
    headers["Accept"] =
      accept;
  }

  if (acceptLanguage) {
    headers["Accept-Language"] =
      acceptLanguage;
  }

  if (range) {
    headers["Range"] =
      range;
  }

  return headers;
}


/*
 * HEALTH
 */

app.get(
  "/api/health",
  async () => {
    let ytDlpVersion =
      "unknown";

    let ffmpegVersion =
      "unknown";

    try {
      const result =
        await execFileAsync(
          "yt-dlp",
          ["--version"]
        );

      ytDlpVersion =
        result.stdout.trim();
    } catch {
      //
    }

    try {
      const result =
        await execFileAsync(
          "ffmpeg",
          ["-version"]
        );

      ffmpegVersion =
        result.stdout
          .split("\n")[0]
          ?.trim() ??
        "unknown";
    } catch {
      //
    }

    return {
      status: "ok",
      name: "CabinTube API",
      version: "0.20.0",

      runtime: {
        node: process.version,
        ytDlp: ytDlpVersion,
        ffmpeg: ffmpegVersion
      }
    };
  }
);


/*
 * RESOLVE
 */

app.post<{
  Body: {
    url?: string;
  };
}>(
  "/api/resolve",
  async (
    request,
    reply
  ) => {
    const url =
      request.body?.url;

    if (!url) {
      return reply
        .code(400)
        .send({
          error: "Missing URL"
        });
    }

    try {
      const video =
        await resolveYouTube(url);

      return {
        success: true,
        video
      };
    } catch (error) {
      app.log.error(error);

      return reply
        .code(400)
        .send({
          success: false,
          error:
            error instanceof Error
              ? error.message
              : "Resolve failed"
        });
    }
  }
);


/*
 * QUEUE
 */

app.get(
  "/api/queue",
  async () => {
    const queue =
      await loadQueue();

    return {
      count: queue.length,
      queue
    };
  }
);


app.post<{
  Body: {
    url?: string;
  };
}>(
  "/api/queue",
  async (
    request,
    reply
  ) => {
    const url =
      request.body?.url;

    if (!url) {
      return reply
        .code(400)
        .send({
          error: "Missing URL"
        });
    }

    try {
      const video =
        await resolveYouTube(url);

      let queue =
        await loadQueue();

      queue =
        queue.filter(
          (entry) =>
            entry.id !== video.id
        );

      queue.unshift(video);

      await saveQueue(queue);

      await upsertShortcutVideo(
        video
      );

      void requestDownload(
        video.id,
        "manual"
      ).catch(
        (error) => {
          app.log.error(
            error,
            "Shortcut/manual download failed"
          );
        }
      );

      return {
        success: true,
        video,
        count: queue.length,
        download:
          "scheduled"
      };
    } catch (error) {
      app.log.error(error);

      return reply
        .code(400)
        .send({
          success: false,
          error:
            error instanceof Error
              ? error.message
              : "Could not add video"
        });
    }
  }
);


app.post<{
  Body: {
    url?: string;
  };
}>(
  "/api/queue/add",
  async (
    request,
    reply
  ) => {
    const url =
      request.body?.url;

    if (!url) {
      return reply
        .code(400)
        .send({
          success: false,
          error: "Missing URL"
        });
    }

    try {
      const video =
        await resolveYouTube(url);

      let queue =
        await loadQueue();

      queue =
        queue.filter(
          (entry) =>
            entry.id !== video.id
        );

      queue.unshift(video);

      await saveQueue(queue);

      await upsertShortcutVideo(
        video
      );

      void requestDownload(
        video.id,
        "manual"
      ).catch(
        (error) => {
          app.log.error(
            error,
            "Shortcut/manual download failed"
          );
        }
      );

      return {
        success: true,
        id: video.id,
        video,
        count: queue.length,
        download:
          "scheduled"
      };
    } catch (error) {
      app.log.error(error);

      return reply
        .code(400)
        .send({
          success: false,
          error:
            error instanceof Error
              ? error.message
              : "Could not add video"
        });
    }
  }
);




app.delete<{
  Params: {
    videoId: string;
  };
}>(
  "/api/queue/:videoId",
  async (
    request,
    reply
  ) => {
    const videoId =
      request.params.videoId;

    const queue =
      await loadQueue();

    const filtered =
      queue.filter(
        (entry) =>
          entry.id !== videoId
      );

    if (filtered.length === queue.length) {
      return reply
        .code(404)
        .send({
          success: false,
          error: "Video not found"
        });
    }

    await saveQueue(filtered);

    return {
      success: true,
      id: videoId,
      count: filtered.length
    };
  }
);

app.delete(
  "/api/queue",
  async () => {
    await saveQueue([]);

    return {
      success: true
    };
  }
);




/*
 * LIBRARY
 */

app.get(
  "/api/library",
  async () => {
    const library =
      await loadLibrary();

    const downloaded =
      library.videos.filter(
        (video) =>
          video.status ===
          "downloaded"
      );

    const cloud =
      library.videos.filter(
        (video) =>
          video.status !==
          "downloaded"
      );

    return {
      success:
        true,
      playlistId:
        library.playlistId,
      playlistUrl:
        library.playlistUrl,
      lastSyncedAt:
        library.lastSyncedAt,
      syncInProgress:
        playlistSyncInProgress,
      syncIntervalMs:
        PLAYLIST_SYNC_MS,
      autoCacheCount:
        AUTO_CACHE_COUNT,
      counts: {
        all:
          library.videos.length,
        downloaded:
          downloaded.length,
        cloud:
          cloud.length,
        downloading:
          library.videos.filter(
            (video) =>
              video.status ===
              "downloading"
          ).length
      },
      downloaded,
      cloud,
      videos:
        library.videos
    };
  }
);


app.post(
  "/api/library/sync",
  async () => {
    await syncPlaylistLibrary();

    const library =
      await loadLibrary();

    return {
      success:
        true,
      lastSyncedAt:
        library.lastSyncedAt,
      count:
        library.videos.length
    };
  }
);


app.post<{
  Params: {
    videoId: string;
  };
}>(
  "/api/library/:videoId/download",
  async (
    request,
    reply
  ) => {
    try {
      const videoId =
        validateVideoId(
          request.params.videoId
        );

      await requestDownload(
        videoId,
        "manual"
      );

      const library =
        await loadLibrary();

      const video =
        library.videos.find(
          (entry) =>
            entry.id ===
            videoId
        );

      return reply
        .code(202)
        .send({
          success:
            true,
          id:
            videoId,
          status:
            video?.status ??
            "cloud",
          message:
            video?.status ===
              "downloaded"
              ? "Already downloaded"
              : "Download scheduled"
        });

    } catch (error) {
      return reply
        .code(400)
        .send({
          success:
            false,
          error:
            error instanceof Error
              ? error.message
              : "Could not schedule download"
        });
    }
  }
);


app.delete<{
  Params: {
    videoId: string;
  };
}>(
  "/api/library/:videoId/download",
  async (
    request,
    reply
  ) => {
    try {
      await removeLocalDownload(
        request.params.videoId
      );

      return {
        success:
          true,
        id:
          request.params.videoId
      };

    } catch (error) {
      const message =
        error instanceof Error
          ? error.message
          : "Could not remove local download";

      return reply
        .code(
          message.includes(
            "currently downloading"
          )
            ? 409
            : 400
        )
        .send({
          success:
            false,
          error:
            message
        });
    }
  }
);


/*
 * PLAYBACK RESOLVER
 */

app.get<{
  Params: {
    videoId: string;
  };
}>(
  "/api/play/:videoId",
  async (
    request,
    reply
  ) => {
    try {
      const localPlayback =
        await getLocalPlayback(
          request.params.videoId
        );

      const playback =
        localPlayback ??
        await getCachedPlayback(
          request.params.videoId
        );

      const mediaPrefix =
        localPlayback
          ? "/api/local-media"
          : "/api/media";

      const {
        sourceUrl: _videoSourceUrl,
        headers: _videoHeaders,
        ...video
      } = playback.video;

      const {
        sourceUrl: _audioSourceUrl,
        headers: _audioHeaders,
        ...audio
      } = playback.audio;

      return {
        success: true,

        playback: {
          id: playback.id,
          title: playback.title,
          duration: playback.duration,

          video: {
            ...video,
            url:
              `${mediaPrefix}/${playback.id}/video`
          },

          audio: {
            ...audio,
            url:
              `${mediaPrefix}/${playback.id}/audio`
          }
        }
      };
    } catch (error) {
      app.log.error(error);

      return reply
        .code(400)
        .send({
          success: false,
          error:
            error instanceof Error
              ? error.message
              : "Playback resolve failed"
        });
    }
  }
);




/*
 * LOCAL MEDIA
 */

app.get<{
  Params: {
    videoId: string;
    kind: string;
  };
}>(
  "/api/local-media/:videoId/:kind",
  async (
    request,
    reply
  ) => {
    try {
      const videoId =
        validateVideoId(
          request.params.videoId
        );

      const kind =
        request.params.kind;

      if (
        kind !== "video" &&
        kind !== "audio"
      ) {
        return reply
          .code(400)
          .send({
            success:
              false,
            error:
              "Media kind must be video or audio"
          });
      }

      const library =
        await loadLibrary();

      const video =
        library.videos.find(
          (entry) =>
            entry.id ===
            videoId
        );

      const relativeFile =
        kind === "video"
          ? video?.localVideoFile
          : video?.localAudioFile;

      if (
        !video ||
        video.status !==
          "downloaded" ||
        !relativeFile
      ) {
        return reply
          .code(404)
          .send({
            success:
              false,
            error:
              "Local media not found"
          });
      }

      const filePath =
        libraryFilePath(
          relativeFile
        );

      const info =
        await stat(
          filePath
        );

      const size =
        info.size;

      const range =
        request.headers.range;

      const contentType =
        kind === "video"
          ? "video/mp4"
          : "audio/mp4";

      reply.header(
        "Accept-Ranges",
        "bytes"
      );

      reply.header(
        "Content-Type",
        contentType
      );

      reply.header(
        "Cache-Control",
        "private, max-age=3600"
      );

      if (!range) {
        reply.header(
          "Content-Length",
          String(size)
        );

        return reply.send(
          createReadStream(
            filePath
          )
        );
      }

      const match =
        /^bytes=(\d+)-(\d*)$/.exec(
          range
        );

      if (!match) {
        reply.header(
          "Content-Range",
          `bytes */${size}`
        );

        return reply
          .code(416)
          .send();
      }

      const start =
        Number(
          match[1]
        );

      const requestedEnd =
        match[2]
          ? Number(match[2])
          : size - 1;

      if (
        !Number.isFinite(start) ||
        !Number.isFinite(
          requestedEnd
        ) ||
        start < 0 ||
        start >= size
      ) {
        reply.header(
          "Content-Range",
          `bytes */${size}`
        );

        return reply
          .code(416)
          .send();
      }

      const end =
        Math.min(
          requestedEnd,
          size - 1
        );

      if (end < start) {
        reply.header(
          "Content-Range",
          `bytes */${size}`
        );

        return reply
          .code(416)
          .send();
      }

      const contentLength =
        end -
        start +
        1;

      reply
        .code(206)
        .header(
          "Content-Range",
          `bytes ${start}-${end}/${size}`
        )
        .header(
          "Content-Length",
          String(
            contentLength
          )
        );

      return reply.send(
        createReadStream(
          filePath,
          {
            start,
            end
          }
        )
      );

    } catch (error) {
      app.log.error(
        error,
        "Local media request failed"
      );

      return reply
        .code(500)
        .send({
          success:
            false,
          error:
            error instanceof Error
              ? error.message
              : "Local media failed"
        });
    }
  }
);


/*
 * MEDIA PROXY
 */

app.get<{
  Params: {
    videoId: string;
    kind: string;
  };
}>(
  "/api/media/:videoId/:kind",
  async (
    request,
    reply
  ) => {
    try {
      const videoId =
        validateVideoId(
          request.params.videoId
        );

      const kind =
        request.params.kind;

      if (
        kind !== "video" &&
        kind !== "audio"
      ) {
        return reply
          .code(400)
          .send({
            success: false,
            error:
              "Media kind must be video or audio"
          });
      }

      let playback =
        await getCachedPlayback(videoId);

      let media =
        kind === "video"
          ? playback.video
          : playback.audio;

      const range =
        request.headers.range;

      const fetchUpstream =
        () =>
          fetch(
            media.sourceUrl,
            {
              method: "GET",

              headers:
                buildUpstreamHeaders(
                  media.headers,
                  range
                ),

              redirect: "follow"
            }
          );

      let upstream =
        await fetchUpstream();

      /*
       * YouTube CDN URLs expire.
       * Re-resolve once on 403/410.
       */

      if (
        upstream.status === 403 ||
        upstream.status === 410
      ) {
        app.log.warn(
          {
            videoId,
            kind,
            status:
              upstream.status
          },
          "Media URL expired - resolving again"
        );

        playbackCache.delete(
          videoId
        );

        playback =
          await getCachedPlayback(
            videoId
          );

        media =
          kind === "video"
            ? playback.video
            : playback.audio;

        upstream =
          await fetchUpstream();
      }

      if (!upstream.ok) {
        app.log.error(
          {
            videoId,
            kind,
            status:
              upstream.status
          },
          "Upstream media request failed"
        );

        return reply
          .code(502)
          .send({
            success: false,
            error:
              `Upstream returned HTTP ${upstream.status}`
          });
      }

      reply.code(
        upstream.status
      );

      const headersToCopy = [
        "content-type",
        "content-length",
        "content-range",
        "accept-ranges",
        "etag",
        "last-modified"
      ];

      for (
        const headerName
        of headersToCopy
      ) {
        const value =
          upstream.headers.get(
            headerName
          );

        if (value) {
          reply.header(
            headerName,
            value
          );
        }
      }

      reply.header(
        "Cache-Control",
        "no-store"
      );

      if (!upstream.body) {
        return reply
          .code(502)
          .send({
            success: false,
            error:
              "Upstream returned no body"
          });
      }

      const stream =
        Readable.fromWeb(
          upstream.body as any
        );

      return reply.send(
        stream
      );
    } catch (error) {
      app.log.error(error);

      return reply
        .code(500)
        .send({
          success: false,
          error:
            error instanceof Error
              ? error.message
              : "Media proxy failed"
        });
    }
  }
);


await mkdir(
  DATA_DIR,
  {
    recursive: true
  }
);

await mkdir(
  VIDEO_DIR,
  {
    recursive: true
  }
);


await app.listen({
  host: "0.0.0.0",
  port: PORT
});


app.log.info(
  `CabinTube listening on port ${PORT}`
);


void syncPlaylistLibrary();

const playlistTimer =
  setInterval(
    () => {
      void syncPlaylistLibrary();
    },
    PLAYLIST_SYNC_MS
  );

playlistTimer.unref();
