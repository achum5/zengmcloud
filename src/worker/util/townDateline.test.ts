import { expect, test } from "vitest";
import { townDateline } from "./townDateline.ts";

test("school towns as AP datelines", () => {
	expect(townDateline("Durham", "NC")).toBe("DURHAM, N.C.");
	expect(townDateline("Chestnut Hill", "MA")).toBe("CHESTNUT HILL, Mass.");
	expect(townDateline("Austin", "TX")).toBe("AUSTIN, Texas");
	expect(townDateline("Chicago", "IL")).toBe("CHICAGO");
	expect(townDateline("Queens", "NY")).toBe("NEW YORK");
	expect(townDateline("Washington", "DC")).toBe("WASHINGTON");
	expect(townDateline("St. Louis", "MO")).toBe("ST. LOUIS");
	expect(townDateline("Pullman", "WA")).toBe("PULLMAN, Wash.");
});
