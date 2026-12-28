import { request } from "node:http";
import { assert, beforeAll, describe, test } from "vitest";
import { roomRules } from "./rules.ts";

// THE RULES OF A ROOM WITH A SERVER, against what whoever has its link could
// write there. Runs only with the Firestore emulator up, as
// src/worker/core/sync/firestoreRules.emulator.test.ts (which has the rules
// everywhere else), and puts its own rules on it:
//   FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 \
//     pnpm exec vitest run --project basketball server/rules.emulator.test.ts

const HOST = process.env.FIRESTORE_EMULATOR_HOST;
const PROJECT = "demo-rules";
const DOCUMENTS = `projects/${PROJECT}/databases/(default)/documents`;

const send = (method: string, path: string, token: string, body?: unknown) =>
	new Promise<{ status: number; body: any }>((resolve, reject) => {
		const req = request(
			`http://${HOST}/${path}`,
			{
				method,
				headers: {
					authorization: `Bearer ${token}`,
					"content-type": "application/json",
				},
			},
			(res) => {
				let text = "";
				res.on("data", (chunk) => {
					text += chunk;
				});
				res.on("end", () => {
					resolve({
						status: res.statusCode!,
						body: text === "" ? undefined : JSON.parse(text),
					});
				});
			},
		);
		req.on("error", reject);
		req.end(body === undefined ? undefined : JSON.stringify(body));
	});

// The server's own, which no rules are for.
const OWNER = "owner";
const base64 = (value: unknown) =>
	Buffer.from(JSON.stringify(value)).toString("base64url");
// Somebody signed in, as the emulator takes it.
const tokenOf = (uid: string) =>
	`${base64({ alg: "none", typ: "JWT" })}.${base64({
		iss: `https://securetoken.google.com/${PROJECT}`,
		aud: PROJECT,
		sub: uid,
		user_id: uid,
		iat: 1_700_000_000,
		exp: 4_000_000_000,
		firebase: { sign_in_provider: "anonymous", identities: {} },
	})}.`;

const NOW = Symbol("the time it's written");
const toValue = (value: unknown): any =>
	value === null
		? { nullValue: null }
		: typeof value === "string"
			? { stringValue: value }
			: typeof value === "boolean"
				? { booleanValue: value }
				: typeof value === "number"
					? { integerValue: String(value) }
					: Array.isArray(value)
						? { arrayValue: { values: value.map(toValue) } }
						: { mapValue: { fields: toFields(value as object) } };
const toFields = (data: object) =>
	Object.fromEntries(
		Object.entries(data)
			.filter(([, value]) => value !== NOW)
			.map(([key, value]) => [key, toValue(value)]),
	);

const commit = async (token: string, write: object) => {
	const { status, body } = await send("POST", `v1/${DOCUMENTS}:commit`, token, {
		writes: [write],
	});
	if (status !== 200 && status !== 403) {
		throw new Error(`${status} ${JSON.stringify(body)}`);
	}
	return status === 200;
};
const put = (token: string, path: string, data: object) =>
	commit(token, {
		update: { name: `${DOCUMENTS}/${path}`, fields: toFields(data) },
		updateTransforms: Object.entries(data)
			.filter(([, value]) => value === NOW)
			.map(([fieldPath]) => ({
				fieldPath,
				setToServerValue: "REQUEST_TIME",
			})),
	});
const remove = (token: string, path: string) =>
	commit(token, { delete: `${DOCUMENTS}/${path}` });
const mayRead = async (token: string, path: string) =>
	(await send("GET", `v1/${DOCUMENTS}/${path}`, token)).status !== 403;

const GM = tokenOf("gm");
const VIEWER = tokenOf("viewer");

let rooms = 0;
const room = async (gms: object | undefined) => {
	const at = `leagues/room${Date.now()}${rooms++}`;
	await put(OWNER, at, { leagueId: "x" });
	await put(OWNER, `${at}/control/v2state`, { version: 3 });
	if (gms) {
		await put(OWNER, `${at}/control/host`, { serverId: "x" });
		await put(OWNER, `${at}/control/gms`, gms);
	}
	return at;
};
const PEOPLE = { teams: {}, people: [], passwords: [], uids: ["gm"] };

const order = (uid: string, more: object = {}) => ({
	tid: -1,
	name: "password",
	param: "K7MQ-2XPA",
	key: "a".repeat(64),
	uid,
	answer: null,
	at: NOW,
	...more,
});

describe.skipIf(!HOST)("the rules of a room with a server", () => {
	beforeAll(async () => {
		const { status, body } = await send(
			"PUT",
			`emulator/v1/projects/${PROJECT}:securityRules`,
			OWNER,
			{
				rules: {
					files: [{ name: "firestore.rules", content: await roomRules() }],
				},
			},
		);
		assert.strictEqual(status, 200, JSON.stringify(body));
	});

	test("a viewer sees the league, and writes nothing of it", async () => {
		const at = await room(PEOPLE);
		for (const path of ["control/gms", "control/v2state", "control/copy"]) {
			assert.isTrue(await mayRead(VIEWER, `${at}/${path}`), path);
		}
		for (const path of [
			"control/gms",
			"control/host",
			"control/v2state",
			"control/authority",
			"control/copy",
			"control/saves",
			"control/about",
			"control/draftReady",
			"control/liveChat",
			"control/liveWatchers",
			"control/triviaScores",
			"control/lotteryReveal",
			"control/liveBroadcast",
			"control/anything",
		]) {
			assert.isFalse(
				await put(VIEWER, `${at}/${path}`, { holderId: "viewer", x: 1 }),
				path,
			);
			assert.isFalse(await remove(VIEWER, `${at}/${path}`), path);
		}
		assert.isFalse(await put(VIEWER, at, { leagueId: "y" }));
		assert.isFalse(await remove(VIEWER, at));
		for (const kind of ["changes", "notifications"]) {
			assert.isFalse(
				await put(VIEWER, `${at}/${kind}/1`, { authorId: "viewer" }),
				kind,
			);
		}
	});

	test("a GM's device writes what is on screens, and nothing of the league", async () => {
		const at = await room(PEOPLE);
		for (const path of ["liveChat", "liveWatchers", "liveBroadcastData_0"]) {
			assert.isTrue(
				await put(GM, `${at}/control/${path}`, { holderId: "gm" }),
				path,
			);
		}
		for (const path of ["gms", "host", "v2state", "authority", "copy"]) {
			assert.isFalse(
				await put(GM, `${at}/control/${path}`, { holderId: "gm" }),
				path,
			);
		}
		assert.isFalse(await remove(GM, at));
	});

	test("nobody but the server gets at what it keeps to itself", async () => {
		const at = await room(PEOPLE);
		for (const path of ["private/discord", "private/phone_gm"]) {
			await put(OWNER, `${at}/${path}`, { json: "{}" });
			for (const token of [GM, VIEWER]) {
				assert.isFalse(await mayRead(token, `${at}/${path}`), path);
				assert.isFalse(await put(token, `${at}/${path}`, { json: "" }), path);
				assert.isFalse(await remove(token, `${at}/${path}`), path);
			}
		}
		assert.isFalse(await mayRead(GM, `${at}/private`));
	});

	test("a team's boards are for its own devices", async () => {
		const at = await room(PEOPLE);
		assert.isTrue(await mayRead(VIEWER, `${at}/boards/3`), "there is none");
		await put(OWNER, `${at}/boards/3`, { uids: ["gm"], fa: null });
		assert.isTrue(await mayRead(GM, `${at}/boards/3`));
		assert.isFalse(await mayRead(VIEWER, `${at}/boards/3`));
		assert.isFalse(await mayRead(GM, `${at}/boards`));
		await put(OWNER, `${at}/boards/3`, { uids: [], fa: null });
		assert.isFalse(await mayRead(GM, `${at}/boards/3`));
		assert.isFalse(await put(GM, `${at}/boards/3`, { uids: ["gm"] }));
		assert.isFalse(await remove(GM, `${at}/boards/3`));
	});

	test("a GM asks for anything, once each, and nobody else sees it", async () => {
		const at = await room(PEOPLE);
		const path = `${at}/orders/one`;
		assert.isTrue(await put(GM, path, order("gm", { name: "main.x" })));
		assert.isFalse(await put(GM, path, order("gm", { name: "main.x" })));
		assert.isTrue(await mayRead(GM, path));
		assert.isFalse(await mayRead(VIEWER, path));
		assert.isFalse(await mayRead(VIEWER, `${at}/orders`));
		for (const wrong of [
			{ uid: "viewer" },
			{ answer: { ok: true } },
			{ more: 1 },
			{ key: "a".repeat(200) },
		]) {
			assert.isFalse(
				await put(GM, `${at}/orders/two`, order("gm", wrong)),
				JSON.stringify(wrong),
			);
		}
	});

	test("a viewer has only a password to ask with, one at a time", async () => {
		const at = await room(PEOPLE);
		const door = `${at}/orders/door_viewer`;
		for (const [path, more] of [
			[`${at}/orders/one`, {}],
			[`${at}/orders/door_gm`, {}],
			[door, { name: "main.releasePlayer" }],
			[door, { name: "give" }],
			[door, { param: "x".repeat(1000) }],
			[door, { uid: "gm" }],
		] as const) {
			assert.isFalse(
				await put(VIEWER, path, order("viewer", more)),
				JSON.stringify([path, more]),
			);
		}
		assert.isTrue(await put(VIEWER, door, order("viewer")));
		assert.isFalse(await mayRead(GM, door));
		await new Promise((resolve) => {
			setTimeout(resolve, 2200);
		});
		// (Not answered yet.)
		assert.isFalse(await put(VIEWER, door, order("viewer")));
		await commit(OWNER, {
			update: {
				name: `${DOCUMENTS}/${door}`,
				fields: toFields({ answer: { ok: false } }),
			},
			updateMask: { fieldPaths: ["answer"] },
		});
		assert.isTrue(await put(VIEWER, door, order("viewer")));
		assert.isFalse(await put(VIEWER, door, order("viewer")));
		assert.isFalse(await remove(VIEWER, door));
	});

	test("a device says who it is in a few words, and only for itself", async () => {
		const at = await room(PEOPLE);
		const mine = `${at}/members/viewer`;
		const said = {
			id: "K7MQ2",
			name: "Bob",
			tid: 3,
			sid: null,
			viewerAt: NOW,
			lastPingAt: NOW,
		};
		assert.isTrue(await put(VIEWER, mine, said));
		const held = { ...said, gameHold: true, gameHoldTid: 3 };
		assert.isTrue(await put(VIEWER, mine, { ...held, gameHoldGid: 7 }));
		assert.isTrue(await put(VIEWER, mine, { ...held, gameHoldGid: null }));
		assert.isFalse(await put(VIEWER, mine, { ...held, gameHoldGid: "x" }));
		for (const more of [
			{ name: "x".repeat(100) },
			{ name: 3 },
			{ fcmToken: "x".repeat(1000) },
			{ viewerAt: "x".repeat(100_000) },
			{ note: "x" },
		]) {
			assert.isFalse(
				await put(VIEWER, mine, { ...said, ...more }),
				Object.keys(more)[0],
			);
		}
		assert.isFalse(await put(VIEWER, `${at}/members/gm`, said));
		assert.isFalse(await remove(VIEWER, `${at}/members/gm`));
		assert.isTrue(await remove(VIEWER, mine));
	});

	test("one whose server is from before there were roles goes on", async () => {
		const at = await room({ teams: {} });
		assert.isTrue(await put(GM, `${at}/orders/one`, order("gm")));
		assert.isTrue(await put(GM, `${at}/control/liveChat`, { holderId: "gm" }));
	});

	test("without a server, a room is as it was", async () => {
		const at = await room(undefined);
		assert.isTrue(
			await put(VIEWER, `${at}/control/gms`, { holderId: "viewer" }),
		);
		assert.isTrue(await put(VIEWER, `${at}/members/viewer`, { note: "x" }));
		assert.isFalse(
			await put(VIEWER, `${at}/control/host`, { holderId: "viewer" }),
		);
	});
});
