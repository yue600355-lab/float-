// components/cloud-sync-bootstrap.tsx
// 多设备实时同步启动器：应用挂载后按配置自动开启云同步（消息/会话/联系人）。

"use client";

import { useEffect } from "react";

import {
  getCloudSyncConfig,
  hasCloudSyncEnv,
  installHooksIfNeeded,
  startCloudSync,
} from "@/lib/cloud-sync";
import { chatDb } from "@/lib/chat-db";

export function CloudSyncBootstrap() {
  useEffect(() => {
    installHooksIfNeeded(chatDb);
    const cfg = getCloudSyncConfig();
    if (cfg.enabled && (hasCloudSyncEnv() || (cfg.url && cfg.anonKey))) {
      void startCloudSync();
    }
  }, []);
  return null;
}
