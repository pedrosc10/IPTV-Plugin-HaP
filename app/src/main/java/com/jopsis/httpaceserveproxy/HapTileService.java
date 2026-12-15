package com.jopsis.httpaceserveproxy;

import android.app.PendingIntent;
import android.content.Intent;
import android.os.Build;
import android.service.quicksettings.Tile;
import android.service.quicksettings.TileService;

import com.streamvault.plugin.hap.HapConfigActivity;

/** Quick Settings tile: start or stop the HaP server with one tap. */
public final class HapTileService extends TileService {
    @Override
    public void onStartListening() {
        refreshTile();
    }

    @Override
    public void onClick() {
        boolean on = ServerTuning.serverOn(this);
        try {
            if (on) {
                HapBridge.stop(this);
            } else if (HapBridge.isExternalPlayerServerEnabled(this)) {
                HapBridge.enableExternalPlayerServer(this);
            } else {
                HapBridge.start(this);
            }
            ServerTuning.setServerOn(this, !on);
        } catch (RuntimeException error) {
            // Some Android versions refuse to start a foreground service from a tile: open the app instead.
            ServiceState.appendLog("tile action failed, opening app: " + error);
            openApp();
        }
        refreshTile();
    }

    @SuppressWarnings("deprecation")
    private void openApp() {
        Intent intent = new Intent(this, HapConfigActivity.class).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
        if (Build.VERSION.SDK_INT >= 34) {
            startActivityAndCollapse(PendingIntent.getActivity(this, 0, intent, PendingIntent.FLAG_IMMUTABLE));
        } else {
            startActivityAndCollapse(intent);
        }
    }

    private void refreshTile() {
        Tile tile = getQsTile();
        if (tile == null) return;
        tile.setState(ServerTuning.serverOn(this) ? Tile.STATE_ACTIVE : Tile.STATE_INACTIVE);
        tile.updateTile();
    }
}
