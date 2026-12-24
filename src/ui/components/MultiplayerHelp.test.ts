import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import { SETUP_SAYS } from "./MultiplayerHelp.tsx";

test("quotes the setup as it is", () => {
	const setup = readFileSync("public/multiplayer_setup.py", "utf8");
	for (const line of Object.values(SETUP_SAYS)) {
		expect(setup).toContain(line);
	}
});
