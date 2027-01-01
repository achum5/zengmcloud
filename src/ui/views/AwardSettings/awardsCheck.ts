import { awardSettingsSchema } from "../../../../common/types.ts";

// What award settings are checked by. Loaded as it's first needed (see
// checkAwards in EditSettings.tsx): what it is made with (zod) takes 4 MB of
// memory for as long as the page is open.
export const check = (awards: unknown) => awardSettingsSchema.safeParse(awards);
