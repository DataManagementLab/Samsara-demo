/// <reference types="vite/client" />

interface ImportMetaEnv {
	readonly SERVER_PORT?: string;
	readonly SERVER_WS_URL?: string;
	readonly SERVER_HTTP_URL?: string;
	readonly QUEUE_WS_URL?: string;
}
