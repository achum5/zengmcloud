// A list taken from best first, where what is taken often goes back in with a
// lower score: a binary heap, as a list of tens of thousands sorted or looked
// through each time was most of a search's time.
export class BestFirst<T> {
	private items: { item: T; score: number }[] = [];

	get size() {
		return this.items.length;
	}

	add(item: T, score: number) {
		const { items } = this;
		let i = items.length;
		const entry = { item, score };
		items.push(entry);
		while (i > 0) {
			const parent = (i - 1) >> 1;
			if (items[parent]!.score >= score) {
				break;
			}
			items[i] = items[parent]!;
			i = parent;
		}
		items[i] = entry;
	}

	take(): T | undefined {
		const { items } = this;
		const top = items[0];
		const last = items.pop();
		if (items.length > 0 && last) {
			let i = 0;
			while (true) {
				let child = 2 * i + 1;
				if (child >= items.length) {
					break;
				}
				if (
					child + 1 < items.length &&
					items[child + 1]!.score > items[child]!.score
				) {
					child += 1;
				}
				if (items[child]!.score <= last.score) {
					break;
				}
				items[i] = items[child]!;
				i = child;
			}
			items[i] = last;
		}
		return top?.item;
	}
}
