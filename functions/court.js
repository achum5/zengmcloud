// Cloud Function: stage a part of a 3D game once, for every device.
//
// A phone that stages a game itself (the court worker, see
// src/ui/views/LiveGame/court3d/stageCourt.ts) has a second copy of the
// engine running beside the picture - 400-600 MB more of the page's memory
// on an iPhone, and the better part of a minute of a core flat out a
// quarter. So the device in charge of simming (or anyone watching) asks
// here instead: each part of the game staged by the very same code, its
// tape kept in Cloud Storage, and every device downloads that. Same code,
// same numbers - every engine stages a game to the same bits (see
// court3d/sameMath.ts).
//
// THE SAME CODE AS THE ASKER'S, whichever build of the site it is on. Each
// build of the site carries its court's staging, bundled for Node, at
// /court/<engine>.mjs and the learned engine's weights at /court/<engine>.bin
// (see tools/build/courtEngine.ts) - <engine> the first 16 hex of the
// SHA-256 of the two. An instance loads the engine an ask names: kept in
// Cloud Storage (court/engines/) from the first time it was asked for, or
// else fetched from the live site and kept there. Only the very bytes that
// hash to the name are ever run. So nothing here is deployed again when how
// a game is staged changes - and a phone still on an older build still has
// its own engine's tapes.
//
// POST ?engine=<engine>, the body a gzipped ask (see court3d/tape.ts's
// packAsk): which part of which game. Answered once the part and its
// strides are kept (200 {done}), straight away when another instance is on
// it (202 {underway}) - the asker reads the tapes as they come, either way -
// or 409 when the engine is not to be had (the asker stages it itself).
//
// Each part is staged by an instance of its own (concurrency 1), so the
// parts of a game asked for together are staged side by side.

const { onRequest } = require("firebase-functions/v2/https");
const { getStorage } = require("firebase-admin/storage");
const { createHash } = require("node:crypto");
const { writeFileSync } = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { pathToFileURL } = require("node:url");
const zlib = require("node:zlib");

// Where the site is (another, for the emulator: COURT_SITE).
const SITE = (process.env.COURT_SITE ?? "https://bbgmcloud.vercel.app").replace(
	/\/$/,
	"",
);
const ENGINES = "court/engines";
const ENGINE = /^[\da-f]{16}$/;

// An engine's name: what its code and weights hash to (see
// tools/build/courtEngine.ts).
const nameOf = (code, weights) =>
	createHash("sha256").update(code).update(weights).digest("hex").slice(0, 16);

const fromSite = async (engine, ext) => {
	const r = await fetch(`${SITE}/court/${engine}.${ext}`, {
		signal: AbortSignal.timeout(30_000),
	});
	return r.ok ? Buffer.from(await r.arrayBuffer()) : undefined;
};

const download = async (file) => {
	try {
		return (await file.download())[0];
	} catch (error) {
		if (error?.code === 404) {
			return undefined;
		}
		throw error;
	}
};

// Each engine loaded once an instance: its staging code, its weights set.
// (Undefined: no such engine. Tried again a minute on.)
const engines = new Map();
const loadEngine = (engine) => {
	let loading = engines.get(engine);
	if (loading) {
		return loading;
	}
	loading = (async () => {
		const bucket = getStorage().bucket();
		const codeFile = bucket.file(`${ENGINES}/${engine}.mjs`);
		const weightsFile = bucket.file(`${ENGINES}/${engine}.bin`);
		let [code, weights] = await Promise.all([
			download(codeFile),
			download(weightsFile),
		]);
		if (!code || !weights || nameOf(code, weights) !== engine) {
			[code, weights] = await Promise.all([
				fromSite(engine, "mjs"),
				fromSite(engine, "bin"),
			]);
			if (!code || !weights || nameOf(code, weights) !== engine) {
				return undefined;
			}
			const kept = {
				resumable: false,
				contentType: "application/octet-stream",
			};
			await Promise.all([
				codeFile.save(code, kept),
				weightsFile.save(weights, kept),
			]).catch((error) => {
				console.error(`court: engine ${engine} not kept`, error);
			});
		}
		// (A file of this load's own: never another's half written.)
		const file = path.join(
			os.tmpdir(),
			`court-${engine}-${process.pid}-${Date.now()}.mjs`,
		);
		writeFileSync(file, code);
		const mod = await import(pathToFileURL(file).href);
		mod.useNets(
			weights.buffer.slice(
				weights.byteOffset,
				weights.byteOffset + weights.byteLength,
			),
		);
		return mod;
	})();
	engines.set(engine, loading);
	const forget = () => {
		setTimeout(() => engines.delete(engine), 60_000);
	};
	loading.then((mod) => {
		if (!mod) {
			forget();
		}
	}, forget);
	return loading;
};

// The bucket as the page reads it: tapes fetched from any site (CORS, GET),
// and gone a month on (a game watched again after that is staged again).
// Set once an instance, only where it is not already.
let bucketSet;
const setBucket = (bucket) => {
	bucketSet ??= (async () => {
		const [meta] = await bucket.getMetadata();
		const cors = meta.cors ?? [];
		if (
			!cors.some((c) => c.origin?.includes("*") && c.method?.includes("GET"))
		) {
			await bucket.setCorsConfiguration([
				...cors,
				{ origin: ["*"], method: ["GET"], maxAgeSeconds: 3600 },
			]);
		}
		const rule = meta.lifecycle?.rule ?? [];
		if (
			!rule.some(
				(r) =>
					r.action?.type === "Delete" &&
					r.condition?.matchesPrefix?.includes("court/"),
			)
		) {
			await bucket.setMetadata({
				lifecycle: {
					rule: [
						...rule,
						{
							action: { type: "Delete" },
							condition: { age: 30, matchesPrefix: ["court/"] },
						},
					],
				},
			});
		}
	})().catch((error) => {
		console.error("court: bucket settings not set", error);
	});
	return bucketSet;
};

// Another instance on the same part: left to it this long, then taken over
// (one that died part way never says so).
const LOCK_MS = 3 * 60_000;
// The most a game's tape may be (a regulation game's is ~20 KB gzipped).
const MOST_ASK = 4 << 20;

const keep = (file, bytes) =>
	file.save(zlib.gzipSync(bytes, { level: 6 }), {
		resumable: false,
		contentType: "application/octet-stream",
		metadata: {
			// (A tape never changes once kept: its name says what it is.)
			cacheControl: "public, max-age=31536000, immutable",
		},
	});

const isTaken = (error) => error?.code === 412 || error?.code === "412";

exports.courtTape = onRequest(
	{
		region: "us-central1",
		memory: "2GiB",
		cpu: 1,
		concurrency: 1,
		timeoutSeconds: 300,
		maxInstances: 24,
		cors: true,
		invoker: "public",
	},
	async (req, res) => {
		res.set("Cache-Control", "no-store");
		if (req.method !== "POST") {
			res.status(405).json({ error: "POST a part to stage" });
			return;
		}
		const engine = String(req.query.engine ?? "");
		if (!ENGINE.test(engine)) {
			res.status(400).json({ error: "no engine" });
			return;
		}
		const body = req.rawBody;
		if (!body || body.length > MOST_ASK) {
			res.status(400).json({ error: "no ask" });
			return;
		}
		const bucket = getStorage().bucket();
		void setBucket(bucket);
		let mod;
		try {
			mod = await loadEngine(engine);
		} catch (error) {
			console.error(`court: engine ${engine} not loaded`, error);
			res.status(500).json({ error: String(error?.message ?? error) });
			return;
		}
		if (!mod) {
			res.status(409).json({ error: `no engine ${engine}` });
			return;
		}
		let ask;
		try {
			ask = mod.readAsk(
				new Uint8Array(zlib.gunzipSync(body, { maxOutputLength: 32 << 20 })),
			);
			if (ask.engine !== engine) {
				throw new Error("another engine's ask");
			}
		} catch (error) {
			res.status(400).json({ error: String(error?.message ?? error) });
			return;
		}
		const hash = createHash("sha256").update(ask.input).digest("hex");
		const tl = bucket.file(mod.tapeName(engine, hash, ask, "tl"));
		const st = bucket.file(mod.tapeName(engine, hash, ask, "st"));
		const lock = bucket.file(`${mod.tapeName(engine, hash, ask, "st")}.lock`);

		// One instance a part: the first to lay down its lock.
		try {
			if ((await st.exists())[0]) {
				res.json({ done: true, kept: true });
				return;
			}
			try {
				await lock.save(String(Date.now()), {
					resumable: false,
					preconditionOpts: { ifGenerationMatch: 0 },
				});
			} catch (error) {
				if (!isTaken(error)) {
					throw error;
				}
				const [meta] = await lock.getMetadata();
				if (Date.now() - Date.parse(meta.timeCreated) < LOCK_MS) {
					res.status(202).json({ underway: true });
					return;
				}
				// (Its instance gone quiet: taken over - unless another just did.)
				await lock.save(String(Date.now()), {
					resumable: false,
					preconditionOpts: { ifGenerationMatch: meta.generation },
				});
			}
		} catch (error) {
			if (isTaken(error) || error?.code === 404) {
				res.status(202).json({ underway: true });
			} else {
				console.error("court: not begun", error);
				res.status(500).json({ error: String(error?.message ?? error) });
			}
			return;
		}

		const began = Date.now();
		let tlMs;
		try {
			const starts = await mod.stagePart(ask.input, ask, async (tape) => {
				tlMs = Date.now() - began;
				await keep(tl, tape);
			});
			await keep(st, starts);
			res.json({ done: true, tlMs, ms: Date.now() - began });
		} catch (error) {
			console.error("court: staging failed", error);
			res.status(500).json({ error: String(error?.message ?? error) });
		} finally {
			await lock.delete().catch(() => undefined);
		}
	},
);
