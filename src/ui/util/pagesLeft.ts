// THE LAST FEW PAGES SHOWN, as they were left, by their place in the browser's
// history: what going back puts up while the page is loaded again (see
// viewManager.tsx showPageLeft). Only what the worker sent for each, which is
// what a page is made from.

export type PageLeft = {
	Component: unknown;
	data: Record<string, unknown>;
	id: string;
	inputs: unknown;
	keepPrevOutputKeys: string[] | undefined;
	lid: number | undefined;
	path: string;
};

// (A phone has little memory to spare, and going back is one or two pages.)
const MAX_PAGES = 6;

// A game being watched: its page is the whole game, too much to hold on to,
// and it can't be come back to anyway.
const NOT_KEPT = new Set(["liveGame", "exhibitionGame"]);

const withoutHash = (path: string) => path.split("#")[0]!;

export const createPagesLeft = () => {
	// Oldest first
	const pages = new Map<number, PageLeft>();

	return {
		get(
			entry: number,
			{ id, lid, path }: Pick<PageLeft, "id" | "lid" | "path">,
		): PageLeft | undefined {
			const page = pages.get(entry);
			if (
				page &&
				page.id === id &&
				page.lid === lid &&
				withoutHash(page.path) === withoutHash(path)
			) {
				return page;
			}
		},
		set(entry: number, page: PageLeft) {
			pages.delete(entry);
			if (NOT_KEPT.has(page.id)) {
				// (A 3D game needs all the memory a phone has: only the page it
				// was opened from stays.)
				for (const other of [...pages.keys()].slice(0, -1)) {
					pages.delete(other);
				}
				return;
			}
			pages.set(entry, page);
			if (pages.size > MAX_PAGES) {
				pages.delete(pages.keys().next().value!);
			}
		},
	};
};
