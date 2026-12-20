/** Client REST centralisé pour OrderMesh SaaS. */
export const Api = {
  async getOverview(city = "ALL", mode = "CONSOLIDATED") {
    const r = await fetch(`/api/overview?city=${encodeURIComponent(city)}&mode=${encodeURIComponent(mode)}`);
    return r.json();
  },
  async getRestaurants(city = "ALL", category = "ALL", q = "") {
    const r = await fetch(`/api/restaurants?city=${encodeURIComponent(city)}&category=${encodeURIComponent(category)}&q=${encodeURIComponent(q)}`);
    return r.json();
  },
  async getGraph(tenant = "ALL") {
    const r = await fetch(`/api/graph?tenant=${encodeURIComponent(tenant)}`);
    return r.json();
  },
  async getAlerts() {
    const r = await fetch("/api/alerts");
    return r.json();
  },
  async decideAlert(alert_id, action, actor) {
    const r = await fetch("/api/alerts/decision", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ alert_id, action, actor }),
    });
    return r.json();
  },
  async simulateOrder(payload) {
    const r = await fetch("/api/simulations/order", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    return r.json();
  },
  async getHealth() {
    const r = await fetch("/api/pipeline/health");
    return r.json();
  },
  async getLogs() {
    const r = await fetch("/api/logs");
    return r.json();
  },
};
