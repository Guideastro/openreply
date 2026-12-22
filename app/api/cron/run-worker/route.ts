import { after, NextRequest, NextResponse } from "next/server";
import { runWorkerPass } from "@/lib/queue/drain";

export const maxDuration = 120;

/**
 * Runs the DM worker without an always-on host. Call it on a schedule (an
 * external scheduler: Vercel's free crons only fire once a day). It answers at
 * once and works afterwards, so a scheduler with a short timeout is fine.
 */
export async function GET(request: NextRequest) {
  const cronSecret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;
  if (
    !cronSecret ||
    request.headers.get("authorization") !== `Bearer ${cronSecret}`
  ) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  after(runWorkerPass);
  return NextResponse.json({ success: true }, { status: 202 });
}
