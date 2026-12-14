<script lang="ts">
  let token = '';
  let yamlText = '';
  let configVersion = '';
  let collectorId = '';
  let working = false;
  let message = '';
  let isError = false;

  async function request(action: 'load' | 'validate' | 'test' | 'save') {
    if (!token) {
      message = 'Zadejte administrační token. Token se ukládá pouze v paměti této obrazovky.';
      isError = true;
      return;
    }
    if (action !== 'load' && !yamlText.trim()) {
      message = 'Nejprve načtěte nebo vložte inventář.';
      isError = true;
      return;
    }
    if (action === 'save' && !configVersion) {
      message = 'Před uložením načtěte aktuální konfiguraci, aby se předešlo přepsání souběžných změn.';
      isError = true;
      return;
    }
    if (action === 'test' && !/^[a-z][a-z0-9_-]{0,62}$/.test(collectorId)) {
      message = 'Zadejte ID jednoho kolektoru, který chcete otestovat.';
      isError = true;
      return;
    }

    working = true;
    message = '';
    isError = false;
    try {
      const method = action === 'load' ? 'GET' : action === 'save' ? 'PUT' : 'POST';
      const endpoint = action === 'load' ? '/api/v1/admin/config' : `/api/v1/admin/config${action === 'save' ? '' : `/${action}`}`;
      const response = await fetch(endpoint, {
        method,
        mode: 'same-origin',
        credentials: 'same-origin',
        cache: 'no-store',
        redirect: 'error',
        headers: {
          Accept: 'application/json',
          Authorization: `Bearer ${token}`,
          ...(action === 'load' ? {} : { 'Content-Type': 'application/json', 'X-HomeMonitor-Request': '1' }),
        },
          ...(action === 'load' ? {} : { body: JSON.stringify({ yaml: yamlText, ...(action === 'test' ? { collector_id: collectorId } : {}), ...(action === 'save' ? { version: configVersion } : {}) }) }),
      });
      if (!response.ok) {
        const detail = response.status === 401 ? 'Token není správný.'
          : response.status === 403 ? 'Požadavek neprošel kontrolou původu.'
          : response.status === 503 ? 'Správa není povolena nebo poller není dostupný.'
          : response.status === 502 ? 'Připojení kolektoru selhalo nebo vypršel jeho časový limit.'
          : response.status === 409 ? 'Konfiguraci mezitím změnil jiný proces. Načtěte aktuální verzi a své změny znovu použijte.'
          : response.status === 422 ? 'Poller konfiguraci odmítl. Zkontrolujte syntaxi, allowlist cílů a dostupnost připojení.'
          : `Požadavek selhal (HTTP ${response.status}).`;
        throw new Error(detail);
      }
      if (action === 'load') {
        const result = await response.json() as { yaml: string; version?: string };
        yamlText = result.yaml;
        configVersion = result.version ?? '';
        message = 'Konfigurace načtena. Přístupové údaje jsou pouze odkazy na proměnné prostředí.';
      } else {
        const result = await response.json() as { version?: string };
        if (action === 'save' && result.version) configVersion = result.version;
        message = action === 'validate' ? 'Konfigurace je platná.'
          : action === 'test' ? 'Test připojení kolektoru prošel.'
          : result.version ? 'Konfigurace byla uložena a atomicky načtena pollerem.' : 'Konfigurace byla uložena, ale novou verzi se nepodařilo načíst.';
      }
    } catch (error) {
      message = error instanceof Error ? error.message : 'Operaci se nepodařilo dokončit.';
      isError = true;
    } finally {
      working = false;
    }
  }
</script>

<section class="card config-manager" aria-labelledby="config-title">
  <div class="section-title">
    <div><p class="eyebrow">SPRÁVA INVENTÁŘE</p><h2 id="config-title">Zařízení, kolektory a alerty</h2><p>Validace, test připojení a bezpečný reload konfigurace.</p></div>
  </div>
  <div class="admin-auth">
    <label>Administrační token
      <input bind:value={token} type="password" autocomplete="off" spellcheck="false" placeholder="Token nastavený provozovatelem" />
    </label>
    <button class="secondary" onclick={() => void request('load')} disabled={working || !token}>Načíst konfiguraci</button>
  </div>
  <label class="yaml-label">Inventář YAML
    <textarea bind:value={yamlText} spellcheck="false" autocapitalize="off" autocomplete="off" placeholder="Načtěte inventář nebo vložte syntetickou vývojovou konfiguraci." rows="18"></textarea>
  </label>
  <p class="help">Tajemství zapisujte pouze jako <code>token_env</code> nebo <code>community_env</code>; jejich hodnoty zůstávají v prostředí polleru. Kolektor dočasně vypnete nastavením <code>enabled: false</code>; interní self-process kolektor vypnout nelze. Síťové cíle musí patřit do explicitního <code>HOMEMONITOR_ALLOWED_TARGET_CIDRS</code>. Široké rozsahy a link-local cíle nejsou povoleny. Loopback je blokován, kromě samostatného vývojového přepínače.</p>
  <div class="admin-actions">
    <button class="secondary" onclick={() => void request('validate')} disabled={working || !yamlText.trim()}>{working ? 'Pracuji…' : 'Validovat'}</button>
    <label class="collector-test">Testovat kolektor ID<input bind:value={collectorId} placeholder="např. router-lab" maxlength="63" /></label>
    <button class="secondary" onclick={() => void request('test')} disabled={working || !yamlText.trim() || !collectorId}>Test připojení</button>
    <button class="primary" onclick={() => void request('save')} disabled={working || !yamlText.trim() || !configVersion}>Uložit a reloadovat</button>
  </div>
  {#if message}<p class="admin-message" class:error={isError} role={isError ? 'alert' : 'status'}>{message}</p>{/if}
</section>

<style>
  .config-manager { margin-top: 14px; }
  .admin-auth { display:flex; align-items:end; gap:10px; margin-bottom:12px; }
  .admin-auth label,.yaml-label,.collector-test { display:grid; gap:5px; color:var(--muted); font-size:10px; font-weight:650; }
  .admin-auth label { flex:1; }
  input,textarea { color:var(--text); background:var(--surface); border:1px solid var(--border); border-radius:7px; padding:9px 10px; font:inherit; }
  input { min-width:0; }
  textarea { width:100%; min-height:20rem; resize:vertical; box-sizing:border-box; font:12px/1.5 ui-monospace,SFMono-Regular,Consolas,monospace; tab-size:2; }
  .help { color:var(--muted); font-size:10px; line-height:1.55; }
  .help code { color:var(--text); }
  .admin-actions { display:flex; align-items:end; flex-wrap:wrap; gap:8px; }
  .collector-test { min-width:145px; }
  .admin-message { padding:9px 11px; border-radius:7px; color:var(--green); background:var(--green-soft); font-size:11px; }
  .admin-message.error { color:var(--red); background:var(--red-soft); }
  .secondary { border:1px solid var(--border); border-radius:7px; background:var(--surface); color:var(--text); padding:8px 11px; font-size:10px; font-weight:650; }
  button:disabled { opacity:.55; }
  @media(max-width:600px) { .admin-auth { align-items:stretch; flex-direction:column; }.admin-actions>* { flex:1 1 40%; }.admin-actions .collector-test { flex:1 1 100%; } textarea { min-height:16rem; } }
</style>
