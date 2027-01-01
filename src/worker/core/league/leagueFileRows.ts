// A LEAGUE FILE READ ROW BY ROW: a JSON object with a list of rows for each
// store ("players": [...]) and a few single values ("version", "meta",
// "gameAttributes", "startingSeason"). However big the file, only the row
// being read is in memory, and the few it's handed on with. It is read as
// bytes: rows nobody asked for are gone over, not made into text or objects.
//
// (Every league file goes through here, small ones too, and any the original
// game wrote or people wrote by hand: any JSON, with any white space.)

import { CUMULATIVE_OBJECTS } from "./leagueFileObjects.ts";

export type LeagueFileRow = {
	key: string;
	value: any;
	// The size of its text in the file.
	bytes: number;
};

// How a key's value is read: each row of its list, the value whole, or not
// at all.
type Reading = "rows" | "few" | "whole" | "skip";

// How many rows are read of a key that only a few are wanted of.
const FEW = 3;

// Rows are handed on together, up to about this much of the file at a time.
const BATCH_BYTES = 512 * 1024;

const QUOTE = 0x22;
const BACKSLASH = 0x5c;
const COMMA = 0x2c;
const COLON = 0x3a;
const OPEN_BRACKET = 0x5b;
const CLOSE_BRACKET = 0x5d;
const OPEN_BRACE = 0x7b;
const CLOSE_BRACE = 0x7d;

const isWhitespace = (byte: number) =>
	byte === 0x20 || byte === 0x0a || byte === 0x0d || byte === 0x09;

export class LeagueFileError extends Error {
	constructor(message: string) {
		super(message);
		this.name = "LeagueFileError";
	}
}

const ENDS_EARLY =
	"The file ends too early. It may not have been downloaded or copied completely.";

type State =
	| "start"
	| "keyOrEnd"
	| "key"
	| "colon"
	| "value"
	| "rowOrEnd"
	| "row"
	| "afterRow"
	| "afterValue"
	| "end";

export class LeagueFileParser {
	private state: State = "start";
	private position = 0;
	private decoder = new TextDecoder();

	private key = "";
	private reading: Reading = "skip";
	private fewLeft = 0;
	private readingOfKey: (key: string) => Reading;
	private onRows: ((key: string) => void) | undefined;
	private keysWithRows = new Set<string>();

	// The value being gone over: a key, a row, or a whole value. Its bytes so
	// far, in the pieces of the file they came in; undefined: not kept.
	private inValue = false;
	private pieces: Uint8Array[] | undefined;
	private valueBytes = 0;
	private valueStart = 0;
	private kind: "string" | "nested" | "plain" = "plain";
	private depth = 0;
	private inString = false;
	private escaped = false;

	private rows: LeagueFileRow[] = [];

	// How much of the file each key takes up.
	readonly keyBytes = new Map<string, number>();

	constructor(
		readingOfKey: (key: string) => Reading,
		onRows?: (key: string) => void,
	) {
		this.readingOfKey = readingOfKey;
		this.onRows = onRows;
	}

	private hasRows() {
		if (!this.keysWithRows.has(this.key)) {
			this.keysWithRows.add(this.key);
			this.onRows?.(this.key);
		}
	}

	private unexpected(byte: number): never {
		throw new LeagueFileError(
			`This isn't a valid JSON file: unexpected ${JSON.stringify(
				String.fromCharCode(byte),
			)} at position ${this.position}${this.key ? ` in "${this.key}"` : ""}.`,
		);
	}

	private startValue(byte: number, keep: boolean) {
		this.inValue = true;
		this.pieces = keep ? [] : undefined;
		this.valueBytes = 0;
		this.valueStart = this.position;
		this.depth = 0;
		this.inString = false;
		this.escaped = false;
		this.kind =
			byte === QUOTE
				? "string"
				: byte === OPEN_BRACE || byte === OPEN_BRACKET
					? "nested"
					: "plain";
	}

	// The value's end in this piece: the index after its last byte, or -1 when
	// it goes on in the next one.
	private findEnd(chunk: Uint8Array, from: number): number {
		const length = chunk.length;
		let i = from;

		if (this.kind === "plain") {
			for (; i < length; i++) {
				const byte = chunk[i]!;
				if (
					byte === COMMA ||
					byte === CLOSE_BRACE ||
					byte === CLOSE_BRACKET ||
					isWhitespace(byte)
				) {
					return i;
				}
			}
			return -1;
		}

		// (In locals: this is the loop every byte of the file goes through.)
		let depth = this.depth;
		let inString = this.inString;
		if (this.escaped && i < length) {
			this.escaped = false;
			i += 1;
		}
		for (; i < length; i++) {
			const byte = chunk[i]!;
			if (inString) {
				if (byte === BACKSLASH) {
					i += 1;
					if (i === length) {
						this.escaped = true;
					}
				} else if (byte === QUOTE) {
					inString = false;
					if (depth === 0) {
						return i + 1;
					}
				}
			} else if (byte === QUOTE) {
				inString = true;
			} else if (byte === OPEN_BRACE || byte === OPEN_BRACKET) {
				depth += 1;
			} else if (byte === CLOSE_BRACE || byte === CLOSE_BRACKET) {
				depth -= 1;
				if (depth === 0) {
					return i + 1;
				}
			}
		}
		this.depth = depth;
		this.inString = inString;
		return -1;
	}

	private parseValue(): unknown {
		const pieces = this.pieces!;
		this.pieces = undefined;

		let bytes: Uint8Array;
		if (pieces.length === 1) {
			bytes = pieces[0]!;
		} else {
			bytes = new Uint8Array(this.valueBytes);
			let offset = 0;
			for (const piece of pieces) {
				bytes.set(piece, offset);
				offset += piece.length;
			}
		}

		try {
			return JSON.parse(this.decoder.decode(bytes));
		} catch (error) {
			throw new LeagueFileError(
				`This isn't a valid JSON file${
					this.key ? `, in "${this.key}"` : ""
				} at position ${this.valueStart}: ${(error as Error).message}`,
			);
		}
	}

	private emit(value: unknown) {
		this.hasRows();
		this.rows.push({ key: this.key, value, bytes: this.valueBytes });
	}

	private endValue() {
		this.inValue = false;

		if (this.state === "key") {
			this.key = String(this.parseValue());
			this.reading = this.readingOfKey(this.key);
			this.fewLeft = FEW;
			this.state = "colon";
			if (!this.keyBytes.has(this.key)) {
				this.keyBytes.set(this.key, 0);
			}
			return;
		}

		this.keyBytes.set(
			this.key,
			this.keyBytes.get(this.key)! + this.valueBytes + 1,
		);

		if (this.state === "row") {
			this.state = "afterRow";
			if (this.pieces) {
				this.emit(this.parseValue());
			}
			return;
		}

		this.state = "afterValue";
		if (this.pieces) {
			const value = this.parseValue();
			if (this.reading === "whole") {
				this.emit(value);
			} else if (typeof value === "object" && value !== null) {
				// Rows by name rather than in a list.
				for (const row of Object.values(value)) {
					this.emit(row);
				}
			}
		}
	}

	// Goes over a piece of the file. Its rows, together with those left from
	// before, come in batches.
	*write(chunk: Uint8Array): Generator<LeagueFileRow[], void, void> {
		const length = chunk.length;
		const chunkStart = this.position;
		let batchBytes = 0;
		let i = 0;

		while (i < length) {
			this.position = chunkStart + i;

			if (this.inValue) {
				const end = this.findEnd(chunk, i);
				const until = end === -1 ? length : end;
				this.pieces?.push(chunk.subarray(i, until));
				this.valueBytes += until - i;
				batchBytes += until - i;
				i = until;
				if (end !== -1) {
					this.endValue();
					if (batchBytes >= BATCH_BYTES && this.rows.length > 0) {
						batchBytes = 0;
						yield this.takeRows();
					}
				}
				continue;
			}

			const byte = chunk[i]!;
			if (isWhitespace(byte)) {
				i += 1;
				continue;
			}

			switch (this.state) {
				case "start": {
					// (EF BB BF: the mark some programs start a text file with.)
					if (byte === OPEN_BRACE) {
						this.state = "keyOrEnd";
					} else if (
						this.position > 2 ||
						byte !== [0xef, 0xbb, 0xbf][this.position]
					) {
						this.unexpected(byte);
					}
					i += 1;
					break;
				}
				case "keyOrEnd":
				case "key": {
					if (byte === QUOTE) {
						this.state = "key";
						this.startValue(byte, true);
					} else if (byte === CLOSE_BRACE && this.state === "keyOrEnd") {
						this.state = "end";
						i += 1;
					} else {
						this.unexpected(byte);
					}
					break;
				}
				case "colon": {
					if (byte !== COLON) {
						this.unexpected(byte);
					}
					this.state = "value";
					i += 1;
					break;
				}
				case "value": {
					if (byte === OPEN_BRACKET && this.reading !== "whole") {
						this.state = "rowOrEnd";
						i += 1;
					} else {
						this.startValue(
							byte,
							this.reading === "rows" || this.reading === "whole",
						);
					}
					break;
				}
				case "rowOrEnd":
				case "row": {
					if (byte === CLOSE_BRACKET && this.state === "rowOrEnd") {
						this.state = "afterValue";
						i += 1;
					} else if (
						byte === COMMA ||
						byte === CLOSE_BRACKET ||
						byte === CLOSE_BRACE
					) {
						this.unexpected(byte);
					} else {
						this.state = "row";
						this.hasRows();
						this.startValue(
							byte,
							this.reading === "few"
								? this.fewLeft-- > 0
								: this.reading !== "skip",
						);
					}
					break;
				}
				case "afterRow": {
					if (byte === COMMA) {
						this.state = "row";
					} else if (byte === CLOSE_BRACKET) {
						this.state = "afterValue";
					} else {
						this.unexpected(byte);
					}
					i += 1;
					break;
				}
				case "afterValue": {
					if (byte === COMMA) {
						this.state = "key";
					} else if (byte === CLOSE_BRACE) {
						this.state = "end";
					} else {
						this.unexpected(byte);
					}
					this.key = "";
					i += 1;
					break;
				}
				default: {
					this.unexpected(byte);
				}
			}
		}

		this.position = chunkStart + length;

		// (The value going on in the next piece keeps its own bytes, not the
		// whole piece they came in.)
		if (this.pieces && this.pieces.length > 0) {
			this.pieces.push(this.pieces.pop()!.slice());
		}

		if (this.rows.length > 0) {
			yield this.takeRows();
		}
	}

	private takeRows() {
		const rows = this.rows;
		this.rows = [];
		return rows;
	}

	end() {
		if (this.state === "start" && this.position === 0) {
			throw new LeagueFileError("The file is empty.");
		}
		if (this.state !== "end") {
			throw new LeagueFileError(ENDS_EARLY);
		}
	}
}

// (What the browser says of a compressed file that stops halfway or is
// damaged is different in each, and says little.)
const readChunk = async (reader: ReadableStreamDefaultReader<Uint8Array>) => {
	try {
		return await reader.read();
	} catch (error) {
		if (error instanceof TypeError) {
			throw new LeagueFileError(
				"The compressed file is damaged or incomplete. It may not have been downloaded or copied completely.",
			);
		}
		throw error;
	}
};

// The rows of a league file, in batches of a few hundred KB: the next piece
// of the file is read once the last batch has been dealt with. keysToRead:
// the stores whose rows are wanted (all of them, if not given), or only a few
// of them; onKey: told
// of each key with anything in it, wanted or not, as it's come to.
export const leagueFileRows = async function* (
	stream: ReadableStream<Uint8Array>,
	{
		keysToRead,
		onKey,
		keyBytes,
	}: {
		keysToRead?: (key: string) => boolean | "few";
		onKey?: (key: string) => void;
		// Filled in with how much of the file each key takes up.
		keyBytes?: Record<string, number>;
	} = {},
): AsyncGenerator<LeagueFileRow[], void, void> {
	const parser = new LeagueFileParser((key) => {
		if (CUMULATIVE_OBJECTS.has(key)) {
			return "whole";
		}
		const wanted = keysToRead === undefined || keysToRead(key);
		return wanted === "few" ? "few" : wanted ? "rows" : "skip";
	}, onKey);

	const reader = stream.getReader();
	let atEnd = false;
	try {
		while (true) {
			const { done, value } = await readChunk(reader);
			if (done) {
				break;
			}
			yield* parser.write(value);
		}
		parser.end();
		atEnd = true;
	} finally {
		// (Something's wrong with it, or nobody wants the rest.)
		if (!atEnd) {
			await reader.cancel().catch(() => {});
		}
	}

	if (keyBytes) {
		for (const [key, bytes] of parser.keyBytes) {
			keyBytes[key] = bytes;
		}
	}
};
