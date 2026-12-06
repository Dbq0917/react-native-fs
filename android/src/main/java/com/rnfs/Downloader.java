package com.rnfs;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import android.os.AsyncTask;
import android.util.Log;

import com.facebook.react.bridge.ReadableMap;
import com.facebook.react.bridge.ReadableMapKeySetIterator;

public class Downloader extends AsyncTask<DownloadParams, long[], DownloadResult> {
  private static final String TAG = "RNFSDownloader";
  private static final Object REGISTRY_LOCK = new Object();
  private static final Map<String, SharedDownload> ACTIVE_DOWNLOADS = new HashMap<>();

  private DownloadParams mParam;
  private DownloadResult res;
  private SharedDownload mShared;
  private Map<String, String> mHeaders;
  private volatile boolean mCancelled;

  private static final class SharedDownload {
    final String key;
    final List<Downloader> subscribers = new ArrayList<>();
    volatile boolean started;
    volatile boolean aborted;
    volatile boolean finished;

    SharedDownload(String key) {
      this.key = key;
    }
  }

  protected DownloadResult doInBackground(DownloadParams... params) {
    mParam = params[0];
    res = new DownloadResult();
    mHeaders = toHeaderMap(mParam.headers);

    String key = DownloadCache.cacheKey(
        mParam.src.toString(), mParam.dest, mHeaders);
    boolean leader = false;

    synchronized (REGISTRY_LOCK) {
      SharedDownload shared = ACTIVE_DOWNLOADS.get(key);
      if (shared == null) {
        shared = new SharedDownload(key);
        ACTIVE_DOWNLOADS.put(key, shared);
        leader = true;
      }
      mShared = shared;
      shared.subscribers.add(this);
    }

    if (leader) {
      mShared.started = true;
      Thread worker = new Thread(new Runnable() {
        public void run() {
          runSharedDownload();
        }
      }, "RNFS-download-" + mParam.src);
      worker.start();
    }

    return res;
  }

  private void runSharedDownload() {
    DownloadResult result = new DownloadResult();
    File tempFile = null;
    DownloadCache.Entry fallback = null;
    DownloadCache.Entry entry = null;

    try {
      DownloadCache.recoverInterruptedCommit(mParam.dest);
      DownloadCache.cleanupPartials(mParam.dest, mParam.src.toString(), null);
      DownloadCache.cleanupPartials(mParam.dest.getParentFile(), 24 * 60 * 60 * 1000L, null);
      fallback = DownloadCache.lookup(
          mParam.dest, mParam.src.toString(), mHeaders);
      if (fallback != null && (!mParam.forceRefresh || mParam.cacheOnly)) {
        result.statusCode = fallback.statusCode;
        result.bytesWritten = fallback.size;
        result.fromCache = true;
        notifyBegin(fallback.statusCode, fallback.size, new HashMap<String, String>());
        finishShared(result);
        return;
      }
      if (fallback == null && mParam.cacheOnly) {
        throw new IOException("Cached file is unavailable for " + mParam.src);
      }

      tempFile = DownloadCache.createPartial(mParam.dest, mParam.src.toString());

      entry = downloadToFile(tempFile, result);
      // Keep the committed record untouched until the file rename succeeds.
      DownloadCache.writePendingBestEffort(mParam.dest, entry);
      if (!DownloadCache.commit(tempFile, mParam.dest)) {
        DownloadCache.clearPending(mParam.dest);
        if (fallback != null) {
          DownloadCache.writeBestEffort(mParam.dest, fallback);
        }
        throw new IOException("Unable to atomically replace " + mParam.dest.getPath());
      }
      tempFile = null;
      if (DownloadCache.writeBestEffort(mParam.dest, entry)) {
        DownloadCache.clearPending(mParam.dest);
      }
    } catch (Exception ex) {
      if (tempFile != null) {
        tempFile.delete();
      }
      DownloadCache.recoverInterruptedCommit(mParam.dest);
      if (mShared.aborted) {
        result.exception = new IOException("Download has been aborted");
      } else if (fallback != null) {
        // The refresh failed, but the previous atomically committed file is intact.
        result.statusCode = fallback.statusCode;
        result.bytesWritten = fallback.size;
        result.fromCache = true;
      } else {
        result.exception = ex;
        Log.w(TAG, "Download failed for " + mParam.src, ex);
      }
    } finally {
      finishShared(result);
    }
  }

  private DownloadCache.Entry downloadToFile(File tempFile, DownloadResult result)
      throws Exception {
    HttpURLConnection connection = null;
    InputStream input = null;
    FileOutputStream fileOutput = null;
    OutputStream output = null;

    try {
      URL requestUrl = mParam.src;
      int statusCode = 0;
      long contentLength = -1;

      for (int redirect = 0; redirect <= 5; redirect++) {
        connection = (HttpURLConnection) requestUrl.openConnection();
        applyHeaders(connection, mHeaders);
        connection.setConnectTimeout(mParam.connectionTimeout);
        connection.setReadTimeout(mParam.readTimeout);
        connection.setInstanceFollowRedirects(false);
        connection.setUseCaches(false);
        connection.connect();

        statusCode = connection.getResponseCode();
        contentLength = getContentLength(connection);
        result.statusCode = statusCode;

        if (statusCode == 301 || statusCode == 302 || statusCode == 303
            || statusCode == 307 || statusCode == 308) {
          String location = connection.getHeaderField("Location");
          connection.disconnect();
          connection = null;
          if (location == null) {
            throw new IOException("HTTP " + statusCode + " without a Location header");
          }
          requestUrl = new URL(requestUrl, location);
          continue;
        }
        break;
      }

      if (statusCode < 200 || statusCode >= 300) {
        throw new IOException("HTTP " + statusCode + " while downloading " + mParam.src);
      }

      notifyBegin(statusCode, contentLength, flattenHeaders(connection.getHeaderFields()));

      input = new BufferedInputStream(connection.getInputStream(), 8 * 1024);
      fileOutput = new FileOutputStream(tempFile);
      output = new BufferedOutputStream(fileOutput, 8 * 1024);
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] data = new byte[8 * 1024];
      long total = 0;
      double lastProgressValue = 0;
      long lastProgressEmitTimestamp = 0;
      int count;

      while ((count = input.read(data)) != -1) {
        if (mShared.aborted) {
          throw new IOException("Download has been aborted");
        }

        output.write(data, 0, count);
        digest.update(data, 0, count);
        total += count;

        if (hasProgressSubscriber()) {
          if (mParam.progressInterval > 0) {
            long timestamp = System.currentTimeMillis();
            if (timestamp - lastProgressEmitTimestamp > mParam.progressInterval) {
              lastProgressEmitTimestamp = timestamp;
              notifyProgress(contentLength, total);
            }
          } else if (mParam.progressDivider <= 0) {
            notifyProgress(contentLength, total);
          } else {
            double progress = Math.round(((double) total * 100) / contentLength);
            if (progress % mParam.progressDivider == 0
                && (progress != lastProgressValue || total == contentLength)) {
              lastProgressValue = progress;
              notifyProgress(contentLength, total);
            }
          }
        }
      }

      if (contentLength >= 0 && total != contentLength) {
        throw new IOException(
            "Incomplete download: expected " + contentLength + " bytes, received " + total);
      }
      if (total <= 0) {
        throw new IOException("Downloaded file is empty");
      }

      output.flush();
      fileOutput.getFD().sync();
      output.close();
      output = null;
      fileOutput = null;

      result.bytesWritten = total;
      return DownloadCache.createEntry(
          mParam.src.toString(),
          mHeaders,
          total,
          hex(digest.digest()),
          statusCode);
    } finally {
      if (output != null) {
        try {
          output.close();
        } catch (IOException ignored) {
        }
      }
      if (input != null) {
        try {
          input.close();
        } catch (IOException ignored) {
        }
      }
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  private void finishShared(DownloadResult result) {
    List<Downloader> subscribers;
    synchronized (REGISTRY_LOCK) {
      if (mShared.finished) {
        return;
      }
      mShared.finished = true;
      if (ACTIVE_DOWNLOADS.get(mShared.key) == mShared) {
        ACTIVE_DOWNLOADS.remove(mShared.key);
      }
      subscribers = new ArrayList<>(mShared.subscribers);
    }

    for (Downloader subscriber : subscribers) {
      try {
        subscriber.deliver(result);
      } catch (RuntimeException ex) {
        Log.w(TAG, "Download completion callback failed", ex);
      }
    }
  }

  private void deliver(DownloadResult sharedResult) {
    DownloadResult delivered = sharedResult;
    if (mCancelled) {
      delivered = new DownloadResult();
      delivered.exception = new IOException("Download has been aborted");
    }
    res = delivered;
    if (mParam.onTaskCompleted != null) {
      mParam.onTaskCompleted.onTaskCompleted(delivered);
    }
  }

  private void notifyBegin(int statusCode, long contentLength, Map<String, String> headers) {
    List<Downloader> subscribers = subscribers();
    for (Downloader subscriber : subscribers) {
      if (!subscriber.mCancelled && subscriber.mParam.onDownloadBegin != null) {
        try {
          subscriber.mParam.onDownloadBegin.onDownloadBegin(statusCode, contentLength, headers);
        } catch (RuntimeException ex) {
          Log.w(TAG, "Download begin callback failed", ex);
        }
      }
    }
  }

  private void notifyProgress(long contentLength, long bytesWritten) {
    List<Downloader> subscribers = subscribers();
    for (Downloader subscriber : subscribers) {
      if (!subscriber.mCancelled && subscriber.mParam.onDownloadProgress != null) {
        subscriber.publishProgress(new long[]{contentLength, bytesWritten});
      }
    }
  }

  private List<Downloader> subscribers() {
    synchronized (REGISTRY_LOCK) {
      return new ArrayList<>(mShared.subscribers);
    }
  }

  private boolean hasProgressSubscriber() {
    synchronized (REGISTRY_LOCK) {
      for (Downloader subscriber : mShared.subscribers) {
        if (!subscriber.mCancelled && subscriber.mParam.onDownloadProgress != null) {
          return true;
        }
      }
      return false;
    }
  }

  private void applyHeaders(HttpURLConnection connection, Map<String, String> headers) {
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      connection.setRequestProperty(entry.getKey(), entry.getValue());
    }
  }

  private Map<String, String> toHeaderMap(ReadableMap headers) {
    Map<String, String> result = new HashMap<>();
    if (headers == null) {
      return result;
    }
    ReadableMapKeySetIterator iterator = headers.keySetIterator();
    while (iterator.hasNextKey()) {
      String key = iterator.nextKey();
      String value = headers.getString(key);
      if (key != null && value != null) {
        result.put(key, value);
      }
    }
    return result;
  }

  private Map<String, String> flattenHeaders(Map<String, List<String>> headerFields) {
    Map<String, String> flattened = new HashMap<>();
    if (headerFields == null) {
      return flattened;
    }
    for (Map.Entry<String, List<String>> entry : headerFields.entrySet()) {
      if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isEmpty()) {
        flattened.put(entry.getKey(), entry.getValue().get(0));
      }
    }
    return flattened;
  }

  private long getContentLength(HttpURLConnection connection) {
    if (android.os.Build.VERSION.SDK_INT >= android.os.Build.VERSION_CODES.N) {
      return connection.getContentLengthLong();
    }
    return connection.getContentLength();
  }

  private static String hex(byte[] bytes) {
    StringBuilder result = new StringBuilder(bytes.length * 2);
    for (byte value : bytes) {
      result.append(String.format("%02x", value & 0xff));
    }
    return result.toString();
  }

  protected void stop() {
    mCancelled = true;
    SharedDownload shared = mShared;
    if (shared == null) {
      return;
    }

    synchronized (REGISTRY_LOCK) {
      boolean hasActiveSubscriber = false;
      for (Downloader subscriber : shared.subscribers) {
        if (!subscriber.mCancelled) {
          hasActiveSubscriber = true;
          break;
        }
      }
      if (!hasActiveSubscriber && !shared.finished) {
        shared.aborted = true;
      }
    }
  }

  @Override
  protected void onProgressUpdate(long[]... values) {
    super.onProgressUpdate(values);
    if (!mCancelled && mParam != null && mParam.onDownloadProgress != null) {
      mParam.onDownloadProgress.onDownloadProgress(values[0][0], values[0][1]);
    }
  }
}
