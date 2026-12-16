import { describe, expect, test } from "vitest";
import { linkPreviewOfPath } from "./linkPreview.ts";

describe("linkPreviewOfPath", () => {
	test("a game's box score is the game", () => {
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/1234")).toEqual({
			kind: "game",
			gid: 1234,
		});
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/1234/")).toEqual({
			kind: "game",
			gid: 1234,
		});
		expect(
			linkPreviewOfPath("/l/3/game_log/special/2026/77/box_score"),
		).toEqual({ kind: "game", gid: 77 });
	});

	test("pages with no card have none", () => {
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/standings")).toBeUndefined();
		expect(linkPreviewOfPath("/l/3/game_log/BOS_1/2026/-1")).toBeUndefined();
		expect(linkPreviewOfPath("/settings")).toBeUndefined();
	});
});
