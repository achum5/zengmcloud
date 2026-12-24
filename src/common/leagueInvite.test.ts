import { assert, describe, test } from "vitest";
import {
	configFrom,
	inviteLink,
	newLeagueCode,
	packConfig,
	readInvite,
	unpackConfig,
} from "./leagueInvite.ts";

const config = configFrom("bbgm-abc", "AIzaKey_-1", "1:123456:web:0a1b2c");
const code = "brisk-falcon-482-x1y2z3";

describe("an online league's link", () => {
	test("is read back, alone or in the message it came in", () => {
		const link = inviteLink("https://play.example.com", { code, config });
		assert.strictEqual(
			link,
			`https://play.example.com/join#${code}~bbgm-abc~AIzaKey_-1~1:123456:web:0a1b2c`,
		);
		for (const text of [
			link,
			`Join my league!\n${link}\n`,
			link.split("#")[1]!,
		]) {
			assert.deepEqual(readInvite(text), { code, config });
		}
	});

	test("carries a project whose addresses can't be worked out", () => {
		const odd = { ...config, authDomain: "auth.example.com" };
		const link = inviteLink("https://play.example.com", { code, config: odd });
		assert.deepEqual(readInvite(link), { code, config: odd });
	});

	test("for its commissioners has their key too", () => {
		const invite = { code, config, commissionerKey: "0a1b2c" };
		const link = inviteLink("https://play.example.com", invite);
		assert.isTrue(link.endsWith("~0a1b2c"));
		assert.deepEqual(readInvite(link), invite);
		const odd = {
			...invite,
			config: { ...config, authDomain: "auth.example.com" },
		};
		assert.deepEqual(
			readInvite(inviteLink("https://play.example.com", odd)),
			odd,
		);
		assert.isUndefined(readInvite(`${link}~more~yet`));
	});

	test("for a GM's other devices has their team's key, last", () => {
		for (const keys of [
			{ teamKey: "3d4e5f" },
			{ commissionerKey: "0a1b2c", teamKey: "3d4e5f" },
		]) {
			const invite = { code, config, ...keys };
			const link = inviteLink("https://play.example.com", invite);
			assert.isTrue(link.endsWith("~3d4e5f"));
			assert.deepEqual(readInvite(link), invite);
			const odd = {
				...invite,
				config: { ...config, authDomain: "auth.example.com" },
			};
			assert.deepEqual(
				readInvite(inviteLink("https://play.example.com", odd)),
				odd,
			);
		}
	});

	test("of the game's own project is the code alone", () => {
		const link = inviteLink("https://play.example.com", { code: "smith 1" });
		assert.deepEqual(readInvite(link), { code: "smith 1" });
		assert.deepEqual(readInvite("smith-dynasty"), { code: "smith-dynasty" });
	});

	test("anything else isn't one", () => {
		for (const text of [
			"",
			"see you at 8",
			"https://play.example.com/l/1/roster",
			"https://play.example.com/join#",
			`${code}~bbgm-abc`,
			"zgm1:nonsense",
		]) {
			assert.isUndefined(readInvite(text), text);
		}
	});
});

test("a project set up by the script comes back in its address", () => {
	assert.deepEqual(unpackConfig(packConfig(config)), config);
	assert.isUndefined(unpackConfig("bbgm-abc~key"));
});

test("a league's code can't be guessed", () => {
	const codes = new Set(Array.from({ length: 50 }, newLeagueCode));
	assert.strictEqual(codes.size, 50);
	for (const each of codes) {
		assert.match(each, /^(?:[a-z]+-){2}\d{3}-[\da-z]{10}$/);
		assert.deepEqual(readInvite(each), { code: each });
	}
});
