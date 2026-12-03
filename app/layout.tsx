import type { Metadata, Viewport } from "next";
import type { ReactNode } from "react";

import { ChatPluginBootstrap } from "@/components/chat-plugin-bootstrap";
import { ChatReasoningVisibilityController } from "@/components/chat-reasoning-visibility-controller";
import { CloudSyncBootstrap } from "@/components/cloud-sync-bootstrap";
import { CSSImportEnhancer } from "@/components/css-import-enhancer";
import { PWAManifestInjector } from "@/components/pwa-manifest-injector";
import { PWARegistrar } from "@/components/pwa-registrar";
import "../styles/fonts.css";
import "./globals.css";

export const viewport: Viewport = {
 width: "device-width",
 initialScale: 1,
 maximumScale: 1,
 userScalable: false,
 viewportFit: "cover",
};

export const metadata: Metadata = {
 title: "float",
 description: "float",
};

export default function RootLayout({
 children
}: Readonly<{
 children: ReactNode;
}>) {
 return (
 
 
 
 
 
 
 
 
 
 
 
 
 
 
 
 
 <CloudSyncBootstrap />
 {children}
 
 
 );
}
