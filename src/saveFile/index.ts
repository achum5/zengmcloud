// Writes a file into the page's own storage on the device, a piece at a time
// as it's made (ui/util/deviceFile.ts), so that a file bigger than the memory
// a page gets can be saved in any browser. In a worker because Safari and
// older Firefoxes write such files only from one.

export type SaveFileMessage =
	| { type: "open"; folder: string; name: string }
	| { type: "write"; piece: Uint8Array<ArrayBuffer> }
	| { type: "close" };

export type SaveFileReply = {
	// What went wrong, if anything
	error?: { name: string; message: string };
};

// (Not in the page's types, as only workers have it. Before Safari 16.4 and
// Chrome 108 more of it returned promises: awaited all the same.)
type AccessHandle = {
	close: () => void | Promise<void>;
	flush: () => void | Promise<void>;
	write: (piece: Uint8Array<ArrayBuffer>, options: { at: number }) => number;
};

let access: AccessHandle | undefined;
let at = 0;

const handle = async (message: SaveFileMessage) => {
	if (message.type === "open") {
		const root = await navigator.storage.getDirectory();
		const folder = await root.getDirectoryHandle(message.folder, {
			create: true,
		});
		const file = await folder.getFileHandle(message.name, { create: true });
		access = await (
			file as unknown as {
				createSyncAccessHandle: () => Promise<AccessHandle>;
			}
		).createSyncAccessHandle();
	} else if (message.type === "write") {
		let left = message.piece;
		while (left.length > 0) {
			const written = access!.write(left, { at });
			if (!(written > 0)) {
				throw new DOMException("No room to write", "QuotaExceededError");
			}
			at += written;
			left = left.subarray(written);
		}
	} else {
		await access!.flush();
		await access!.close();
	}
};

let before = Promise.resolve();
self.addEventListener("message", ({ data }: MessageEvent<SaveFileMessage>) => {
	before = before.then(async () => {
		let reply: SaveFileReply = {};
		try {
			await handle(data);
		} catch (error) {
			const { name, message } = error as Error;
			reply = { error: { name, message } };
		}
		self.postMessage(reply);
	});
});
