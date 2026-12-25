// 离线导出版的接口：导出时与结果数据一起内嵌进页面，按接口约定第 5 节在浏览器里应答，口径与只读 API 相同。
// 数据在 window.OFFLINE_DATA：bodies 是各代号的响应体，games 是 recommender_games 的结果文件。
(() => {
  const { bodies, games: pool } = window.OFFLINE_DATA;
  const LIMIT = 20;
  const FIELDS = ["appid", "name", "primary_tag", "is_free", "original_price", "positive_rate", "review_count"];
  const games = pool ? pool.data.games : [];
  const byId = new Map(games.map(g => [g.appid, g]));
  const head = pool ? { status: pool.status, generated_at: pool.generated_at, data_as_of: pool.data_as_of, notice: pool.notice } : null;
  const NOT_READY = { status: "not_ready", generated_at: null, data_as_of: null, notice: "分析结果尚未生成，请先运行分析。", data: null };
  const fail = message => { throw new Error(message); };

  // 5.12：游戏已按评测数降序、appid 升序排好；appid 等于 q 的排第一，其余保持原顺序。
  function search(query, offset) {
    let found = games;
    if (query) {
      const needle = query.toLowerCase();
      const exact = /^[0-9]+$/.test(query) ? Number(query) : null;
      found = games.filter(g => g.appid === exact || g.name.toLowerCase().includes(needle)
        || (g.name_en || "").toLowerCase().includes(needle)
        || (g.primary_tag !== null && g.primary_tag.name.toLowerCase().includes(needle)));
      found = [...found.filter(g => g.appid === exact), ...found.filter(g => g.appid !== exact)];
    }
    const page = found.slice(offset, offset + LIMIT).map(g => ({ appid: g.appid, name: g.name, primary_tag: g.primary_tag, review_count: g.review_count }));
    return { ...head, data: { query, offset, total: found.length, games: page } };
  }

  // 5.13
  function game(appid) {
    const g = byId.get(appid);
    if (!g) fail(`appid ${appid} 不在追踪池内。`);
    return { ...head, data: { game: Object.fromEntries(FIELDS.map(k => [k, g[k]])), recommendations: g.recommendations } };
  }

  window.OFFLINE_API = async path => {
    const [route, qs] = path.split("?");
    const params = new URLSearchParams(qs || "");
    if (route === "recommender/search") {
      const query = (params.get("q") || "").trim();
      const offset = params.get("offset");
      if (query.length > 100) fail("参数不合法：q 去掉首尾空白后不能超过 100 个字符。");
      if (offset !== null && !/^[0-9]{1,9}$/.test(offset)) fail("参数不合法：offset 必须是 1–9 位数字。");
      return pool ? search(query, Number(offset || 0)) : NOT_READY;
    }
    const m = /^recommender\/games\/(.*)$/.exec(route);
    if (m) {
      if (!/^[1-9][0-9]*$/.test(m[1])) fail("参数不合法：appid 必须是正整数。");
      return pool ? game(Number(m[1])) : NOT_READY;
    }
    if (route in bodies) return bodies[route];
    fail("路径不存在。");
  };
})();
