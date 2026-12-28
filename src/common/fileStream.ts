// How much of a file is read at a time, and handed on at a time. (Handed on
// in smaller pieces than it's read in: a compressed piece can unpack to
// twenty times its size, and all of what it unpacks to is held at once.)
const READ_BYTES = 4 * 1024 * 1024;
const PIECE_BYTES = 256 * 1024;

// A FILE, PIECE BY PIECE, NEVER MORE THAN A FEW MB OF IT IN MEMORY. The
// browser's own file.stream() can't be used for that: Safari's reads on as
// fast as the disk goes, however slowly the file is taken in, so all of a
// 2 GB file sat in memory a few seconds after it was opened (measured in
// WebKit 26, 2026-12-28) - and iOS puts down a tab at 1-2 GB. A slice of the
// file is read only once asked for, in every browser.
export const fileStream = (file: Blob): ReadableStream<Uint8Array> => {
	let position = 0;
	let read = new Uint8Array();
	let used = 0;

	return new ReadableStream<Uint8Array>(
		{
			async pull(controller) {
				if (used >= read.byteLength) {
					if (position >= file.size) {
						controller.close();
						return;
					}
					read = new Uint8Array(
						await file.slice(position, position + READ_BYTES).arrayBuffer(),
					);
					if (read.byteLength === 0) {
						throw new Error("The file could not be read to its end.");
					}
					position += read.byteLength;
					used = 0;
				}

				// (A copy: what it goes to may take the piece's memory over.)
				const piece = read.slice(used, used + PIECE_BYTES);
				used += piece.byteLength;
				controller.enqueue(piece);
			},
			cancel() {
				read = new Uint8Array();
			},
		},
		{ highWaterMark: 0 },
	);
};
