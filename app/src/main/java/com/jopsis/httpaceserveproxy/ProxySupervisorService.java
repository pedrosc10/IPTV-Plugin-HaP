package com.jopsis.httpaceserveproxy;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.net.wifi.WifiManager;
import android.os.PowerManager;
import android.os.IBinder;

import com.streamvault.plugin.hap.HapConfigActivity;
import com.streamvault.plugin.hap.R;

import java.io.File;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ProxySupervisorService extends Service {
    static final String ACTION_START = "com.jopsis.httpaceserveproxy.START";
    static final String ACTION_STOP = "com.jopsis.httpaceserveproxy.STOP";
    static final String ACTION_RESTART = "com.jopsis.httpaceserveproxy.RESTART";
    static final String ACTION_RESTART_PROXY = "com.jopsis.httpaceserveproxy.RESTART_PROXY";
    static final String ACTION_START_IPFS = "com.jopsis.httpaceserveproxy.START_IPFS";
    static final String ACTION_STOP_IPFS = "com.jopsis.httpaceserveproxy.STOP_IPFS";
    static final String ACTION_KEEP_ALIVE = "com.jopsis.httpaceserveproxy.KEEP_ALIVE";

    private static final String CHANNEL_ID = "proxy";
    private static final int NOTIFICATION_ID = 42;
    private static final int ACE_HTTP_PORT = 6878;
    private static final int ACE_API_PORT = 62062;

    private AceServeRuntime aceServe;
    private IpfsRuntime ipfs;
    private volatile Thread supervisorThread;
    private volatile Thread proxyThread;
    private volatile Thread proxyRestartThread;
    private volatile Thread ipfsSupervisorThread;
    private volatile Thread ipfsStopThread;
    private PowerManager.WakeLock wakeLock;
    private WifiManager.WifiLock wifiLock;
    private ScheduledExecutorService watchdog;
    private volatile boolean serverWanted;
    private int unhealthyTicks;
    private long lastRecoveryAt;
    private String lastNotificationText = "";
    private volatile long lastStreamActivityAt;
    private volatile boolean idleCountdownShown;

    @Override
    public void onCreate() {
        super.onCreate();
        LogFile.init(this);
        aceServe = new AceServeRuntime(this);
        ipfs = new IpfsRuntime(this);
        HttpAceProxyNative.initHttpBridge();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent == null && !ServerTuning.serverOn(this)) {
            // Sticky restart by Android after the server was stopped (or never started): stay off.
            stopSelf();
            return START_NOT_STICKY;
        }
        String action = intent == null ? ACTION_START : intent.getAction();
        if (ACTION_KEEP_ALIVE.equals(action)) {
            if (!serverWanted) {
                stopSelf();
                return START_NOT_STICKY;
            }
            lastStreamActivityAt = System.currentTimeMillis();
            ServiceState.appendLog("idle timer reset by user");
            ScheduledExecutorService w = watchdog;
            if (w != null) w.execute(this::refreshStatusNotification);
            return START_STICKY;
        }
        if (ACTION_STOP.equals(action)) {
            startForeground(NOTIFICATION_ID, buildNotification(getString(R.string.status_stopping), false));
            ServerTuning.setServerOn(this, false);
            stopAll(true);
            serverWanted = false;
            stopWatchdog();
            stopIpfsForShutdown();
            releaseKeepAwakeLocks();
            clearNotification();
            stopSelf();
            return START_NOT_STICKY;
        }
        if (ACTION_START_IPFS.equals(action)) {
            startForeground(NOTIFICATION_ID, buildNotification(getString(R.string.status_starting), true));
            acquireKeepAwakeLocks();
            startIpfsAsync();
            return START_STICKY;
        }
        if (ACTION_STOP_IPFS.equals(action)) {
            startForeground(NOTIFICATION_ID, buildNotification(getString(R.string.status_starting), ServiceState.desiredRunning));
            stopIpfsAsync();
            return START_STICKY;
        }
        ServiceState.desiredRunning = true;
        startForeground(NOTIFICATION_ID, buildNotification(getString(R.string.status_starting), true));
        acquireKeepAwakeLocks();
        serverWanted = true;
        ServerTuning.setServerOn(this, true);
        lastStreamActivityAt = System.currentTimeMillis();
        startWatchdog();
        if (ACTION_RESTART_PROXY.equals(action)) {
            startProxyRestart();
            return START_STICKY;
        }
        if (ACTION_RESTART.equals(action)) {
            stopAll(false);
        }
        // IPFS first: playlist sources may live on the local IPFS gateway, and the
        // proxy loads them as soon as it starts (see waitForIpfsBeforeProxy).
        maybeAutoStartIpfs();
        startAll();
        return START_STICKY;
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    @Override
    public void onTaskRemoved(Intent rootIntent) {
        if (!ServiceState.desiredRunning) {
            stopAll(true);
            stopIpfsForShutdown();
            clearNotification();
            stopSelf();
        }
        super.onTaskRemoved(rootIntent);
    }

    @Override
    public void onDestroy() {
        serverWanted = false;
        stopWatchdog();
        stopAll(true);
        stopIpfsForShutdown();
        releaseKeepAwakeLocks();
        clearNotification();
        super.onDestroy();
    }

    private synchronized void startAll() {
        BackendBlockDetector.reset();
        if (supervisorThread != null && supervisorThread.isAlive()) return;
        ServiceState.desiredRunning = true;
        supervisorThread = new Thread(this::runSupervisor, "proxy-supervisor");
        supervisorThread.start();
    }

    private void runSupervisor() {
        try {
            ServiceState.error("");
            ServiceState.phase("Preparing assets");
            prepareProxyAssets();
            aceServe.prepare();

            ServiceState.phase("Starting AceServe");
            aceServe.start();
            ServiceState.aceRunning = waitForAceServe();
            if (!ServiceState.aceRunning) throw new IllegalStateException("AceServe did not open local ports");

            waitForIpfsBeforeProxy();
            ServiceState.phase("Starting HTTPAceProxy");
            startProxyThread();
            if (!waitForProxyReady()) throw new IllegalStateException("HTTPAceProxy did not open local port");

            ServiceState.phase("Running");
            updateNotification(ProxyExposure.notificationText(this));
        } catch (Exception e) {
            ServiceState.error(e.toString());
            ServiceState.phase("Failed");
            updateNotification(getString(R.string.status_failed));
            stopAll(false);
        }
    }

    private void maybeAutoStartIpfs() {
        if (!IpfsSettings.isEnabled(this)) return;
        if (ServiceState.ipfsRunning) return;
        startIpfsAsync();
    }

    private synchronized void startIpfsAsync() {
        ServiceState.ipfsDesiredRunning = true;
        if (ipfsSupervisorThread != null && ipfsSupervisorThread.isAlive()) return;
        ipfsSupervisorThread = new Thread(this::runIpfsSupervisor, "ipfs-supervisor");
        ipfsSupervisorThread.start();
    }

    private void runIpfsSupervisor() {
        if (IpfsSettings.mode(this) == IpfsSettings.Mode.EXTERNAL) {
            runIpfsExternalSupervisor();
        } else {
            runIpfsEmbeddedSupervisor();
        }
    }

    private void runIpfsEmbeddedSupervisor() {
        try {
            ServiceState.ipfsError("");
            ServiceState.ipfsPhase("Preparing");
            ipfs.prepare();

            ServiceState.ipfsPhase("Starting");
            ipfs.start();
            boolean ready = waitForIpfsReady();
            ServiceState.ipfsRunning = ready;
            if (!ready) throw new IllegalStateException("IPFS daemon did not open its API/gateway ports");

            ServiceState.ipfsPhase("Running");
        } catch (Exception e) {
            ServiceState.ipfsError(e.toString());
            ServiceState.ipfsPhase("Failed");
            ipfs.stop();
            ServiceState.ipfsRunning = false;
        }
    }

    private void runIpfsExternalSupervisor() {
        ServiceState.ipfsError("");
        ServiceState.ipfsPhase("Starting");
        String host = IpfsSettings.externalHost(this);
        int port = IpfsSettings.externalPort(this);
        if (host.isEmpty()) {
            ServiceState.ipfsError("External IPFS host is not set");
            ServiceState.ipfsPhase("Failed");
            ServiceState.ipfsRunning = false;
            return;
        }
        boolean reachable = HealthClient.waitForTcp(host, port, 10000);
        ServiceState.ipfsRunning = reachable;
        if (!reachable) {
            ServiceState.ipfsError("External IPFS node " + host + ":" + port + " is not reachable");
            ServiceState.ipfsPhase("Failed");
            return;
        }
        ServiceState.ipfsPhase("Running");
    }

    private boolean waitForIpfsReady() {
        boolean apiOk = IpfsHealthClient.waitForApi(IpfsSettings.API_HOST, IpfsSettings.API_PORT, 45000);
        boolean gatewayOk = apiOk
                && HealthClient.waitForTcp(ProxyExposure.LOCAL_HOST, IpfsSettings.gatewayPort(this), 15000);
        return apiOk && gatewayOk;
    }

    private synchronized void stopIpfsAsync() {
        ServiceState.ipfsDesiredRunning = false;
        if (ipfsStopThread != null && ipfsStopThread.isAlive()) return;
        ipfsStopThread = new Thread(() -> {
            ServiceState.ipfsPhase("Stopping");
            ipfs.stop();
            ServiceState.ipfsRunning = false;
            ServiceState.ipfsPhase("Stopped");
        }, "ipfs-stop");
        ipfsStopThread.start();
    }

    private void stopIpfsForShutdown() {
        ServiceState.ipfsDesiredRunning = false;
        if (ipfs != null) ipfs.stop();
        ServiceState.ipfsRunning = false;
        ServiceState.ipfsPhase("Stopped");
    }

    private synchronized void startProxyRestart() {
        ServiceState.desiredRunning = true;
        if (proxyRestartThread != null && proxyRestartThread.isAlive()) return;
        proxyRestartThread = new Thread(this::runProxyRestart, "proxy-restart");
        proxyRestartThread.start();
    }

    private void runProxyRestart() {
        try {
            ServiceState.error("");
            ServiceState.phase("Restarting HTTPAceProxy");
            updateNotification(getString(R.string.message_restarting_proxy));

            waitForActiveSupervisor();
            if (aceServe == null || !aceServe.isRunning()) {
                ServiceState.appendLog("proxy restart requested without AceServe; starting all");
                startAll();
                return;
            }

            prepareProxyAssets();
            if (!stopProxyOnly(10000)) {
                throw new IllegalStateException("HTTPAceProxy did not stop before restart");
            }

            ServiceState.phase("Starting HTTPAceProxy");
            startProxyThread();
            if (!waitForProxyReady()) throw new IllegalStateException("HTTPAceProxy did not open local port");

            ServiceState.phase("Running");
            updateNotification(ProxyExposure.notificationText(this));
        } catch (Exception e) {
            ServiceState.error(e.toString());
            ServiceState.phase("Failed");
            updateNotification(getString(R.string.status_proxy_restart_failed));
            stopProxyOnly(3000);
        }
    }

    private void waitForActiveSupervisor() throws InterruptedException {
        Thread thread = supervisorThread;
        if (thread == null || thread == Thread.currentThread() || !thread.isAlive()) return;
        ServiceState.appendLog("waiting for active supervisor before proxy restart");
        thread.join(90000);
        if (thread.isAlive()) throw new IllegalStateException("Timed out waiting for service startup");
    }

    private boolean waitForProxyReady() {
        boolean proxyOk = HealthClient.waitForTcp(ProxyExposure.LOCAL_HOST, ProxyExposure.PROXY_PORT, 90000);
        ServiceState.proxyRunning = proxyOk || HttpAceProxyNative.nativeIsRunning();
        return ServiceState.proxyRunning;
    }

    private synchronized void startProxyThread() {
        if (proxyThread != null && proxyThread.isAlive()) return;
        File root = new File(getFilesDir(), "httpaceproxy");
        String aioPlugins = PlaylistCatalog.loadAioPlugins(this);
        ServiceState.appendLog("aio plugins: " + aioPlugins);
        String userM3uSources = PlaylistCatalog.selectedUserM3uSourcesConfig(this);
        String customPlaylistPath = CustomPlaylistCatalog.playlistPath(this);
        String httpHost = ProxyExposure.listenHost(this);
        ServiceState.appendLog("proxy listen: " + httpHost + ":" + ProxyExposure.PROXY_PORT);
        HttpAceProxyNative.nativeSetTuning(
                ServerTuning.clientTimeout(this),
                ServerTuning.videoTimeout(this),
                ServerTuning.reconnectAttempts(this));
        proxyThread = new Thread(() -> {
            try {
                HttpAceProxyNative.start(
                        "127.0.0.1",
                        ACE_API_PORT,
                        ACE_HTTP_PORT,
                        httpHost,
                        ProxyExposure.PROXY_PORT,
                        root.getAbsolutePath(),
                        PlaylistCatalog.enabledPluginsCsv(),
                        aioPlugins,
                        userM3uSources,
                        customPlaylistPath,
                        8,
                        3);
            } catch (Throwable t) {
                ServiceState.error("proxy: " + t);
            } finally {
                ServiceState.proxyRunning = false;
            }
        }, "httpaceproxy");
        proxyThread.start();
    }

    private boolean waitForAceServe() {
        long deadline = System.currentTimeMillis() + 90000;
        while (System.currentTimeMillis() < deadline) {
            if (HealthClient.waitForTcp("127.0.0.1", ACE_HTTP_PORT, 250)
                    && HealthClient.waitForTcp("127.0.0.1", ACE_API_PORT, 250)) {
                return true;
            }
            if (!aceServe.isRunning()) {
                throw new IllegalStateException("AceServe process exited before opening local ports");
            }
        }
        return false;
    }

    private synchronized void stopAll() {
        stopAll(true);
    }

    private synchronized void stopAll(boolean showStoppedPhase) {
        ServiceState.desiredRunning = false;
        if (showStoppedPhase) ServiceState.phase("Stopping");
        try {
            HttpAceProxyNative.nativeStop();
        } catch (Throwable t) {
            ServiceState.appendLog("proxy stop failed: " + t);
        }
        waitForProxyThread(3000);
        if (aceServe != null) aceServe.stop();
        ServiceState.aceRunning = false;
        ServiceState.proxyRunning = false;
        if (showStoppedPhase) ServiceState.phase("Stopped");
    }

    private synchronized boolean stopProxyOnly(long timeoutMillis) {
        try {
            HttpAceProxyNative.nativeStop();
        } catch (Throwable t) {
            ServiceState.appendLog("proxy stop failed: " + t);
        }
        boolean stopped = waitForProxyThread(timeoutMillis);
        if (stopped) ServiceState.proxyRunning = false;
        return stopped;
    }

    private void clearNotification() {
        try {
            stopForeground(STOP_FOREGROUND_REMOVE);
        } catch (Throwable t) {
            ServiceState.appendLog("stopForeground failed: " + t);
        }
        NotificationManager manager = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        if (manager != null) manager.cancel(NOTIFICATION_ID);
    }

    private boolean waitForProxyThread(long timeoutMillis) {
        Thread thread = proxyThread;
        if (thread == null) return true;
        if (!thread.isAlive()) {
            if (proxyThread == thread) proxyThread = null;
            return true;
        }
        try {
            thread.join(timeoutMillis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        boolean stopped = !thread.isAlive();
        if (stopped && proxyThread == thread) proxyThread = null;
        return stopped;
    }

    private void prepareProxyAssets() throws Exception {
        File root = new File(getFilesDir(), "httpaceproxy");
        File marker = new File(root, ".prepared-v1");
        if (!marker.exists()) {
            AssetCopier.copyTree(this, "httpaceproxy", root);
            if (!marker.createNewFile()) throw new IllegalStateException("Cannot mark proxy assets prepared");
        }
        CustomPlaylistCatalog.writePlaylist(this);
    }

    private Notification buildNotification(String text) {
        return buildNotification(text, ServiceState.desiredRunning);
    }

    private Notification.Action notificationAction(int icon, String title, String action, int requestCode) {
        Intent intent = new Intent(this, ProxySupervisorService.class).setAction(action);
        PendingIntent pending = PendingIntent.getService(this, requestCode, intent,
                PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
        return new Notification.Action.Builder(
                android.graphics.drawable.Icon.createWithResource(this, icon), title, pending).build();
    }

    private Notification buildNotification(String text, boolean persistent) {
        NotificationManager manager = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        NotificationChannel channel = new NotificationChannel(
                CHANNEL_ID,
                "HaP",
                NotificationManager.IMPORTANCE_LOW);
        manager.createNotificationChannel(channel);

        Intent launchIntent = new Intent(this, HapConfigActivity.class);
        PendingIntent pendingIntent = PendingIntent.getActivity(this, 0, launchIntent, PendingIntent.FLAG_IMMUTABLE);

        Notification.Builder builder = new Notification.Builder(this, CHANNEL_ID)
                .setContentTitle("HaP")
                .setContentText(text)
                .setSmallIcon(android.R.drawable.stat_sys_upload_done)
                .setContentIntent(pendingIntent)
                .setCategory(Notification.CATEGORY_SERVICE)
                .setAutoCancel(false)
                .setOngoing(persistent);
        if (persistent && serverWanted) {
            builder.addAction(notificationAction(android.R.drawable.ic_media_pause,
                    getString(R.string.action_stop_server), ACTION_STOP, 1));
            if (idleCountdownShown) {
                builder.addAction(notificationAction(android.R.drawable.ic_menu_recent_history,
                        getString(R.string.action_keep_alive), ACTION_KEEP_ALIVE, 2));
            }
        }
        Notification notification = builder.build();
        if (persistent) {
            notification.flags |= Notification.FLAG_ONGOING_EVENT | Notification.FLAG_NO_CLEAR;
        }
        return notification;
    }

    private void updateNotification(String text) {
        NotificationManager manager = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        manager.notify(NOTIFICATION_ID, buildNotification(text));
    }

    /**
     * Keeps the CPU and Wi-Fi radio awake while HaP serves streams. Without these
     * locks Android may suspend the device or power-save the Wi-Fi when the screen
     * is locked, which drops LAN clients (TiviMate, Kodi...) mid-stream.
     */
    @SuppressWarnings("deprecation")
    private synchronized void acquireKeepAwakeLocks() {
        try {
            if (wakeLock == null) {
                PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
                if (pm != null) {
                    wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "HaP::Server");
                    wakeLock.setReferenceCounted(false);
                }
            }
            if (wakeLock != null && !wakeLock.isHeld()) wakeLock.acquire();
            if (wifiLock == null) {
                WifiManager wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
                if (wm != null) {
                    wifiLock = wm.createWifiLock(WifiManager.WIFI_MODE_FULL_HIGH_PERF, "HaP::Server");
                    wifiLock.setReferenceCounted(false);
                }
            }
            if (wifiLock != null && !wifiLock.isHeld()) wifiLock.acquire();
            ServiceState.appendLog("keep-awake locks acquired");
        } catch (Throwable t) {
            ServiceState.appendLog("keep-awake lock failed: " + t);
        }
    }

    private synchronized void releaseKeepAwakeLocks() {
        try {
            if (wifiLock != null && wifiLock.isHeld()) wifiLock.release();
            if (wakeLock != null && wakeLock.isHeld()) wakeLock.release();
        } catch (Throwable t) {
            ServiceState.appendLog("keep-awake lock release failed: " + t);
        }
    }

    private synchronized void startWatchdog() {
        if (watchdog != null) return;
        watchdog = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "hap-watchdog"));
        watchdog.scheduleWithFixedDelay(this::watchdogTick, 20, 15, TimeUnit.SECONDS);
    }

    private synchronized void stopWatchdog() {
        if (watchdog == null) return;
        watchdog.shutdownNow();
        watchdog = null;
    }

    private static boolean isAlive(Thread thread) {
        return thread != null && thread.isAlive();
    }

    /**
     * Every 15 s: if the engine or proxy stopped answering for two checks in a
     * row, restart what died (at most once a minute). When healthy, refresh the
     * notification with live stream stats.
     */
    private void watchdogTick() {
        try {
            if (!serverWanted) return;
            if (isAlive(supervisorThread) || isAlive(proxyRestartThread)) return;
            if (idleStopDue()) {
                idleStop();
                return;
            }
            boolean aceUp = aceServe != null && aceServe.isRunning()
                    && HealthClient.waitForTcp("127.0.0.1", ACE_HTTP_PORT, 1500);
            boolean proxyUp = HealthClient.waitForTcp(ProxyExposure.LOCAL_HOST, ProxyExposure.PROXY_PORT, 1500);
            if (aceUp && proxyUp) {
                unhealthyTicks = 0;
                if ("Running".equals(ServiceState.phase)) refreshStatusNotification();
                return;
            }
            if (++unhealthyTicks < 2) return;
            long now = System.currentTimeMillis();
            if (now - lastRecoveryAt < 60_000) return;
            lastRecoveryAt = now;
            unhealthyTicks = 0;
            ServiceState.appendLog("watchdog: engine=" + (aceUp ? "up" : "down")
                    + " proxy=" + (proxyUp ? "up" : "down") + ", recovering");
            if (!aceUp) {
                stopAll(false);
                startAll();
            } else {
                startProxyRestart();
            }
        } catch (Throwable t) {
            ServiceState.appendLog("watchdog error: " + t);
        }
    }

    private void refreshStatusNotification() {
        String text;
        boolean idle = false;
        if (BackendBlockDetector.blocked) {
            text = getString(R.string.status_backend_blocked);
        } else {
            text = ProxyExposure.notificationText(this);
            try {
                List<ConnectedClientsClient.Client> clients = ConnectedClientsClient.load();
                if (!clients.isEmpty()) {
                    lastStreamActivityAt = System.currentTimeMillis();
                    int peers = 0;
                    int speed = 0;
                    for (ConnectedClientsClient.Client client : clients) {
                        peers = Math.max(peers, client.peers);
                        speed = Math.max(speed, client.speedDownKbps);
                    }
                    text = text + " · " + getString(R.string.status_stream_details, clients.size(), peers, speed);
                } else {
                    int minutesLeft = idleMinutesLeft();
                    if (minutesLeft >= 0) {
                        idle = true;
                        text = getString(R.string.status_idle_countdown, Math.max(1, minutesLeft));
                    }
                }
            } catch (Exception ignored) {
                // Stats unavailable: keep the base text and don't count this as idle time.
                lastStreamActivityAt = System.currentTimeMillis();
            }
        }
        if (!text.equals(lastNotificationText) || idle != idleCountdownShown) {
            lastNotificationText = text;
            idleCountdownShown = idle;
            updateNotification(text);
        }
    }

    /** Minutes until the idle auto-stop, or -1 when it is disabled. */
    private int idleMinutesLeft() {
        int limit = ServerTuning.idleStopMinutes(this);
        if (limit <= 0) return -1;
        long idleMs = System.currentTimeMillis() - lastStreamActivityAt;
        return (int) Math.ceil((limit * 60_000L - idleMs) / 60_000.0);
    }

    private boolean idleStopDue() {
        int limit = ServerTuning.idleStopMinutes(this);
        return limit > 0 && System.currentTimeMillis() - lastStreamActivityAt >= limit * 60_000L;
    }

    /** Same as a manual stop, triggered after the configured minutes without any channel streaming. */
    private void idleStop() {
        // Re-check right before stopping: a channel may have started since the last tick.
        try {
            if (!ConnectedClientsClient.load().isEmpty()) {
                lastStreamActivityAt = System.currentTimeMillis();
                return;
            }
        } catch (Exception ignored) {
            // Proxy not answering: nothing can be streaming through it.
        }
        ServiceState.appendLog("idle auto-stop: no channel streamed for "
                + ServerTuning.idleStopMinutes(this) + " min");
        serverWanted = false;
        ServerTuning.setServerOn(this, false);
        stopAll(true);
        stopIpfsForShutdown();
        releaseKeepAwakeLocks();
        clearNotification();
        stopSelf();
        ScheduledExecutorService w;
        synchronized (this) {
            w = watchdog;
            watchdog = null;
        }
        if (w != null) w.shutdown();
    }

    /**
     * If IPFS is enabled, wait (bounded) for its gateway before starting the proxy,
     * so playlist sources served from the local gateway load on the first try.
     */
    private void waitForIpfsBeforeProxy() throws InterruptedException {
        if (!IpfsSettings.isEnabled(this)) return;
        long deadline = System.currentTimeMillis() + 60_000;
        ServiceState.phase("Waiting for IPFS");
        while (System.currentTimeMillis() < deadline) {
            if (ServiceState.ipfsRunning) return;
            if ("Failed".equals(ServiceState.ipfsPhase)) break;
            Thread.sleep(500);
        }
        ServiceState.appendLog("IPFS not ready; starting proxy anyway (IPFS sources may fail)");
    }
}
