import { afterEach, assert, beforeEach, describe, test, vi } from "vitest";
import { dropboxStream } from "./dropbox.ts";

// Dropbox's side of an upload, as its API's documentation has it.
class FakeDropbox {
	uploaded = new Uint8Array();
	biggestRequest = 0;
	closed = false;
	saved = new Map<string, number>();

	// What goes wrong with which request (counted from 1): it never gets there,
	// or it does and its answer never comes back.
	wrong: Record<number, "cut" | "lost" | 429 | 503>;
	requests = 0;
	constructor(wrong: FakeDropbox["wrong"] = {}) {
		this.wrong = wrong;
	}

	private error(tag: object, summary: string) {
		return Response.json(
			{ error_summary: summary, error: tag },
			{ status: 409 },
		);
	}

	fetch = async (url: string, { headers, body }: any) => {
		this.requests += 1;
		const wrong = this.wrong[this.requests];
		if (wrong === "cut") {
			throw new TypeError("Failed to fetch");
		}
		if (typeof wrong === "number") {
			return new Response("busy", { status: wrong });
		}
		const response = await this.answer(url, headers, body);
		if (wrong === "lost") {
			throw new TypeError("Failed to fetch");
		}
		return response;
	};

	private async answer(url: string, headers: any, body: any) {
		if (url.endsWith("/files/get_metadata")) {
			const size = this.saved.get(JSON.parse(body).path);
			return size === undefined
				? this.error({ ".tag": "path" }, "path/not_found/")
				: Response.json({ ".tag": "file", size });
		}
		if (url.endsWith("/sharing/create_shared_link_with_settings")) {
			return Response.json({
				url: `https://www.dropbox.com${JSON.parse(body).path}`,
			});
		}

		const arg = JSON.parse(headers["Dropbox-API-Arg"]);
		const finish = url.endsWith("/finish");
		const bytes = new Uint8Array(await body.arrayBuffer());
		this.biggestRequest = Math.max(this.biggestRequest, bytes.length);

		if (arg.cursor) {
			const wrong = this.closed
				? { ".tag": "closed" }
				: arg.cursor.offset === this.uploaded.length
					? undefined
					: {
							".tag": "incorrect_offset",
							correct_offset: this.uploaded.length,
						};
			if (wrong) {
				return this.error(
					finish ? { ".tag": "lookup_failed", lookup_failed: wrong } : wrong,
					wrong[".tag"],
				);
			}
		}

		const uploaded = new Uint8Array(this.uploaded.length + bytes.length);
		uploaded.set(this.uploaded);
		uploaded.set(bytes, this.uploaded.length);
		this.uploaded = uploaded;

		if (finish) {
			this.closed = true;
			this.saved.set(arg.commit.path, uploaded.length);
			return Response.json({ path_display: arg.commit.path });
		}
		return Response.json(arg.cursor ? null : { session_id: "a" });
	}
}

const SIZE = 20_000_000;
const PIECE = 300_000;
const file = Uint8Array.from({ length: SIZE }, (_, i) => (i * 7919) >> 8);

const save = async (dropbox: FakeDropbox) => {
	vi.stubGlobal("fetch", dropbox.fetch);
	let url: string | undefined;
	let position = 0;
	const saving = new ReadableStream<Uint8Array>({
		pull(controller) {
			if (position >= SIZE) {
				controller.close();
				return;
			}
			controller.enqueue(file.slice(position, position + PIECE));
			position += PIECE;
		},
	}).pipeTo(
		dropboxStream({
			accessToken: "a",
			filename: "league.json",
			lid: 1,
			onAbortDone: () => {},
			onComplete: (url2) => {
				url = url2;
			},
		}),
	);
	saving.catch(() => {});
	await vi.runAllTimersAsync();
	await saving;
	return url;
};

const isWhole = ({ uploaded }: FakeDropbox) =>
	uploaded.length === file.length &&
	uploaded.every((byte, i) => byte === file[i]);

describe("dropboxStream", () => {
	beforeEach(() => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
	});
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	test("the file, a piece at a time", async () => {
		const dropbox = new FakeDropbox();
		assert.strictEqual(
			await save(dropbox),
			"https://dl.dropbox.com/league.json",
		);
		assert.isTrue(isWhole(dropbox));
		assert.isAtMost(dropbox.biggestRequest, 9_000_000);
	});

	test("connections cut off, Dropbox busy, answers lost", async () => {
		// (Pieces 1, 2 and 3, saving it, the link)
		const dropbox = new FakeDropbox({
			1: "cut",
			3: "lost",
			5: 429,
			6: "lost",
			8: 503,
			9: "lost",
		});
		assert.strictEqual(
			await save(dropbox),
			"https://dl.dropbox.com/league.json",
		);
		assert.isTrue(isWhole(dropbox));
		assert.strictEqual(dropbox.saved.size, 1);
	});

	test("no connection for good is an error", async () => {
		const dropbox = new FakeDropbox(
			Object.fromEntries(
				Array.from({ length: 20 }, (_, i) => [i + 2, "cut" as const]),
			),
		);
		let error;
		try {
			await save(dropbox);
		} catch (error_) {
			error = error_;
		}
		assert.match(String(error), /Failed to fetch/);
	});
});
