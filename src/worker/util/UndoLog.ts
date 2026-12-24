// Return true for success, false for failure
type Undo = () => Promise<boolean>;

type InvalidateOn = "advanceDay" | "leagueChange" | "newPhase" | "transaction";

export class UndoLog {
	private nextKey: number;
	private whose: () => unknown;
	private log: Map<
		number,
		{
			invalidateOn: Set<InvalidateOn>;
			undo: Undo;
			by: unknown;
		}
	> = new Map();

	// `whose`: who is doing what is being done. What somebody else did isn't
	// theirs to undo.
	constructor(firstKey = 0, whose: () => unknown = () => undefined) {
		this.nextKey = firstKey;
		this.whose = whose;
	}

	add(undo: Undo, invalidateOn: InvalidateOn[]) {
		const key = this.nextKey;
		this.nextKey += 1;

		this.log.set(key, {
			invalidateOn: new Set(invalidateOn),
			undo,
			by: this.whose(),
		});

		return key;
	}

	remove(key: number) {
		this.log.delete(key);
	}

	invalidate(type: InvalidateOn) {
		for (const [key, entry] of this.log) {
			if (entry.invalidateOn.has(type)) {
				this.remove(key);
			}
		}
	}

	// Every entry, whatever it was waiting on. For when the league changed
	// under us in a way no entry can anticipate - another device's changes
	// arriving through cloud sync - so an undo can never write over them.
	invalidateAll() {
		this.log.clear();
	}

	async undo(key: number) {
		const entry = this.log.get(key);
		if (entry && entry.by === this.whose()) {
			const response = await entry.undo();
			this.remove(key);
			return response;
		}

		return false;
	}
}
