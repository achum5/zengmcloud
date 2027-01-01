// THE LAST FEW PAGES SHOWN, as they were left: what going back puts up while
// the page is loaded again (see viewManager.tsx showPageLeft). Only what the
// worker sent for each, which is what a page is made from, and one of each
// address: a page opened twice is one page, so going back to the first of them
// never puts up what it was before the second.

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

type Address = Pick<PageLeft, "id" | "lid" | "path">;

const keyOf = ({ id, lid, path }: Address) =>
	`${id}|${lid ?? ""}|${path.split("#")[0]}`;

export const createPagesLeft = () => {
	// Oldest first
	const pages = new Map<string, PageLeft>();

	return {
		get(address: Address): PageLeft | undefined {
			return pages.get(keyOf(address));
		},
		set(page: PageLeft) {
			const key = keyOf(page);
			pages.delete(key);
			if (NOT_KEPT.has(page.id)) {
				// (A 3D game needs all the memory a phone has: only the page it
				// was opened from stays.)
				for (const other of [...pages.keys()].slice(0, -1)) {
					pages.delete(other);
				}
				return;
			}
			pages.set(key, page);
			if (pages.size > MAX_PAGES) {
				pages.delete(pages.keys().next().value!);
			}
		},
	};
};
