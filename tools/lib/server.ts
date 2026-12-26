import { createReadStream, readFileSync } from "node:fs";
import http from "node:http";
import path from "node:path";
import os from "node:os";
import { styleText } from "node:util";
import type { AddressInfo } from "node:net";

const DEFAULT_PORT = 3000;

const mimeTypes: Record<string, string> = {
	".bmp": "image/bmp",
	".css": "text/css",
	".gif": "image/gif",
	".html": "text/html",
	".ico": "image/x-icon",
	".jpeg": "image/jpeg",
	".jpg": "image/jpeg",
	".js": "text/javascript",
	".json": "application/json",
	".map": "application/json",
	".mp3": "audio/mpeg",
	".png": "image/png",
	".svg": "image/svg+xml",
	".webmanifest": "application/manifest+json",
	".woff": "font/woff",
	".woff2": "font/woff2",
};

const BUILD_DIR = path.resolve("build");

// WHAT THE LIVE SITE SAYS ABOUT A FILE IT HAS (vercel.json's routes after
// "hit"): a script, named for its version or for what is in it, never changes.
// Not only fewer questions asked. Told to ask again each time (Vercel's own
// way), Safari gives every worker started a copy of its scripts of its own, and
// each copy stays in the page's memory after its worker is gone. A 3D game
// starts one for each stretch it builds and more for its players' heads, some
// 5 MB left behind by each (WebKit, 2026-12-26: ten workers left ten copies,
// now one is shared). Only there for a file the site has, and a script it
// doesn't have is a 404 and not the page: the page under a script's name, kept
// for a year, would be a game that never loads.
type Route = {
	handle?: string;
	src?: string;
	headers?: Record<string, string>;
};
const liveHeaders = (): Route[] => {
	const { routes } = JSON.parse(readFileSync("vercel.json", "utf8")) as {
		routes: Route[];
	};
	return routes
		.slice(routes.findIndex(({ handle }) => handle === "hit") + 1)
		.filter(({ src, headers }) => src && headers);
};

const sendFile = (
	res: http.ServerResponse,
	filename: string,
	live: Route[] = [],
) => {
	const filePath = path.resolve(BUILD_DIR, filename);

	res.setHeader("Cache-Control", "no-cache");

	if (!filePath.startsWith(BUILD_DIR)) {
		res.writeHead(403, {
			"Content-Type": "text/plain",
		});
		res.end("Forbidden");
		return;
	}

	// Rather than checking if the file exists first, just try to read it and show a 404 if that fails. Wait until there is something to read before sending headers, because for a directory the error happens on read rather than on open.
	const stream = createReadStream(filePath);

	stream.once("readable", () => {
		const ext = path.extname(filename);
		let mimeType = mimeTypes[ext];
		if (mimeType === undefined) {
			console.log(`Unknown mime type for extension "${ext}" in ${filename}`);
			mimeType = "application/octet-stream";
		}

		for (const { src, headers } of live) {
			if (new RegExp(`^${src!}$`).test(`/${filename}`)) {
				for (const [name, value] of Object.entries(headers!)) {
					res.setHeader(name, value);
				}
			}
		}
		res.writeHead(200, {
			"Content-Type": mimeType,
		});

		stream.pipe(res);
	});

	stream.on("error", (error: NodeJS.ErrnoException) => {
		if (res.headersSent) {
			// Already started sending the file, so all we can do is give up
			res.destroy(error);
			return;
		}

		if (error.code === "ENOENT" || error.code === "EISDIR") {
			console.log(`404 ${filename}`);
			res.writeHead(404, {
				"Content-Type": "text/plain",
			});
			res.end("404 Not Found");
		} else {
			console.log(`500 ${filename} ${error.message}`);
			res.writeHead(500, {
				"Content-Type": "text/plain",
			});
			res.end("500 Internal Server Error");
		}
	});
};

const showStatic = (url: string, res: http.ServerResponse, live: Route[]) => {
	sendFile(res, url.slice(1), live);
};
const showIndex = (res: http.ServerResponse) => {
	sendFile(res, "index.html");
};

// https://stackoverflow.com/a/15075395/786644
const getIpAddress = () => {
	const interfaces = os.networkInterfaces();
	for (const devName in interfaces) {
		const aliases = interfaces[devName];
		if (aliases) {
			for (const alias of aliases) {
				if (
					alias.family === "IPv4" &&
					alias.address !== "127.0.0.1" &&
					!alias.internal
				) {
					return alias.address;
				}
			}
		}
	}
	return "0.0.0.0";
};

const PREFIXES_STATIC = [
	"/audio/",
	"/css/",
	"/files/",
	"/fonts/",
	"/gen/",
	"/ico/",
	"/img/",
	"/manifest",

	// Not worth the confusion unless the service worker is being worked on
	//"/sw.js",
];

const styleUrl = (url: string) => {
	const parts = url.split(":");
	if (parts.length === 3) {
		return `${styleText("cyan", `${parts[0]!}:${parts[1]!}:`)}${styleText("cyanBright", parts[2]!)}`;
	}
	return styleText("cyan", url);
};

const listen = (server: http.Server, host: string, port: number) =>
	new Promise((resolve, reject) => {
		const onError = (error: any) => {
			server.off("listening", onListening);

			if (error.code === "EADDRINUSE") {
				resolve(false);
			} else {
				reject(error);
			}
		};

		const onListening = () => {
			server.off("error", onError);
			resolve(true);
		};

		server.once("error", onError);
		server.once("listening", onListening);
		server.listen(port, host);
	});

const listenOnAvailablePort = async (server: http.Server, host: string) => {
	const NUM_PORTS_TO_TRY = 100;
	const maxPort = DEFAULT_PORT + NUM_PORTS_TO_TRY - 1;
	for (let port = DEFAULT_PORT; port <= maxPort; port++) {
		if (await listen(server, host, port)) {
			return port;
		}
	}

	// Fall back to arbitrary port
	await listen(server, host, 0);
	const { port } = server.address() as AddressInfo;
	return port;
};

export const startServer = async ({
	exposeToNetwork,
	asLive = false,
	waitForBuild,
}: {
	exposeToNetwork: boolean;
	// With the live site's own headers: a build served, not files being worked on
	asLive?: boolean;
	waitForBuild: (() => Promise<void> | undefined) | undefined;
}) => {
	const live = asLive ? liveHeaders() : [];
	const server = http.createServer(async (req, res) => {
		if (waitForBuild) {
			const wait = waitForBuild();
			if (wait) {
				await wait;
			}
		}

		const { pathname } = new URL(req.url!, localUrl);

		if (PREFIXES_STATIC.some((prefix) => pathname.startsWith(prefix))) {
			showStatic(pathname, res, live);
		} else {
			showIndex(res);
		}
	});

	const port = await listenOnAvailablePort(
		server,
		exposeToNetwork ? "0.0.0.0" : "localhost",
	);
	const localUrl = `http://localhost:${port}`;

	console.log("🏀🏈 ZenGM dev server ⚾🏒\n");
	console.log(`> Local: ${styleUrl(localUrl)}`);
	if (exposeToNetwork) {
		console.log(`> Network: ${styleUrl(`http://${getIpAddress()}:${port}`)}`);
	} else {
		console.log(`> Network: ${styleText("dim", "use --host to expose")}`);
	}
};
