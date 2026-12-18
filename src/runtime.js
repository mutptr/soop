const original = new URL(document.currentScript.src);
original.hash = "soop_direct";

globalThis.__soopDirectHls = () => {
  delete globalThis.__soopDirectHls;
  try {
    install();
  } catch (error) {
    LivePlayer = function () {
      throw error;
    };
    throw error;
  }
};
document.write(
  `<script src="${original.href}"></script><script>__soopDirectHls()</script>`,
);

function install() {
  const chunks = globalThis.webpackChunklivetest;
  if (!Array.isArray(chunks)) throw new Error("SOOP webpack runtime missing");

  chunks.push([
    ["soop-direct-hls"],
    {},
    (require) => {
      const state = require(4683).A;
      const StreamConnector = require(5269).A;
      if (
        typeof state.getIsSdkHls !== "function" ||
        typeof state.shouldTryToConnectAgentFirst !== "function" ||
        typeof state.WARNING_shouldConnectToAgentForHighQuality !== "function" ||
        typeof state.isPlaybackApiBroad !== "function" ||
        typeof StreamConnector.prototype.loadStreamUrl !== "function"
      ) {
        throw new Error("Unsupported SOOP player contract");
      }

      state.getIsSdkHls = () => false;
      state.WARNING_shouldConnectToAgentForHighQuality = () => false;
      state.shouldTryToConnectAgentFirst = () => false;
      state.isQualityConnectToAgent = () => false;
      // 방송 입장 시 PC Playback API(resolvePlayback)·로그인 변경 시 서명 쿠키 갱신 요청 생략
      state.isPlaybackApiBroad = () => false;
      state.bUsePlaybackApi = false;

      StreamConnector.prototype.loadStreamUrl = async function () {
        const bjid = state.szBjId;
        const bno = Number(state.originBroadNo);
        const authResponse = await fetch(apiUrl, {
          method: "POST",
          credentials: "omit",
          cache: "no-store",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ bjid, bno }),
        });
        if (!authResponse.ok) throw new Error(await authResponse.text());
        const playback = await authResponse.json();
        if (playback.bj_id !== bjid || playback.broad_no !== bno) {
          throw new Error("SOOP mobile playback broadcast mismatch");
        }

        const manager = new URL(playback.resource_manager_url);
        manager.search = new URLSearchParams({
          broad_key: `${bno}-common-master-hls`,
          return_type: playback.cdn,
          use_cors: "true",
          cors_origin_url: location.host,
          player_mode: state.mode,
        });
        const assignmentResponse = await fetch(manager, {
          credentials: "omit",
          cache: "no-store",
        });
        if (!assignmentResponse.ok) {
          throw new Error(`SOOP HLS assignment: ${assignmentResponse.status}`);
        }
        const assignment = await assignmentResponse.json();
        if (assignment.result !== "1" || !assignment.view_url) {
          throw new Error("SOOP HLS assignment unavailable");
        }
        const aid = playback.hls_authentication_key.auto;
        if (!aid) throw new Error("SOOP mobile HLS credential missing");
        const url = new URL(assignment.view_url);
        url.searchParams.set("aid", aid);
        if (state.szBjId !== bjid || Number(state.originBroadNo) !== bno) {
          throw new Error("Broadcast changed during HLS assignment");
        }

        state.szAID = aid;
        state.szStreamUrl = url.href;
        state.isLowLatency = false;
        this.streamer.isUsingAgent = false;
        this.streamer.config.broadInfo = state;
        await this.streamer.requestHlsToMakeMedia();
        return true;
      };
    },
  ]);
}
