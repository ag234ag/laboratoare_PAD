# Books MCP Server (FastMCP 2.x)

Server MCP (Model Context Protocol) pentru Books API-ul din laboratorul 4. Un model (de exemplu Claude) poate lista, citi, crea, înlocui, modifica și șterge cărți pe `house-1` și `house-2`, prin gateway-ul Nginx din AWS.

- Cadru: [FastMCP](https://gofastmcp.com) 2.x (`fastmcp>=2.14,<3`; la scrierea documentului se instalează 2.14.7).
- Limbaj: Python 3.12+, gestionat cu [uv](https://docs.astral.sh/uv/).
- Transport: stdio (clientul MCP pornește serverul ca subproces).
- Țintă: gateway-ul din cloud, `http://ab708d2c2062d4f9691a266315ec16e2-5bf07ed2ad6919a6.elb.eu-central-1.amazonaws.com` (documentația Swagger la `/docs/`, contractul la `/openapi.json`).

## 1. Ce este MCP și de ce un server pentru acest API

MCP este un protocol deschis prin care un model descoperă și apelează „tool-uri" expuse de un server. Fără MCP, modelul ar trebui să știe URL-uri, headere și formate de corp. Cu MCP, serverul îi spune ce poate face (nume, descriere, parametri tipați), iar modelul doar alege tool-ul și argumentele.

Books API-ul are CRUD pe `/books`, protejat cu două headere:

| Header | Rol |
|---|---|
| `X-API-Key` | cheia verificată de Nginx; fără ea gateway-ul răspunde `401` |
| `X-Data-House` | alege nodul de date (`house-1` sau `house-2`); fiecare house are propria bază MongoDB |

Scrierile primesc opțional `X-Priority: high | normal`, care stabilește prioritatea evenimentului de sincronizare dintre cele două house-uri.

## 2. Arhitectură

```mermaid
flowchart LR
    M[Claude / client MCP] <-->|stdio, protocol MCP| S[server.py<br/>FastMCP, 6 tool-uri]
    S --> C[books_client.py<br/>httpx async]
    C -->|X-API-Key + X-Data-House| G[Gateway Nginx, AWS]
    G --> H1[house-1: API + MongoDB]
    G --> H2[house-2: API + MongoDB]
    H1 <-->|RabbitMQ, sync-service| H2
```

| Fișier | Responsabilitate |
|---|---|
| `server.py` | înregistrează cele 6 tool-uri și pornește serverul pe stdio; transformă erorile în `ToolError` |
| `books_client.py` | singurul modul care vorbește HTTP; pune headerele, mapează erorile |
| `validation.py` | validări locale (house, prioritate, ID de 24 hex, text nevid) înainte de orice cerere |
| `config.py` | citește `LAB_API_KEY`, `BOOKS_API_URL`, `DEFAULT_HOUSE` din mediu sau din `.env` |
| `errors.py` | `BooksApiError`, `ConfigError` |
| `demo.py` | demonstrație pe cloud, prin client MCP real |
| `tests/` | teste pe fiecare modul |

Separarea respectă SOLID: tool-urile nu știu de HTTP, clientul nu știe de MCP, iar configurația se injectează prin constructor. Un tool nou se adaugă în `server.py` și în `BooksClient`, fără să se modifice celelalte.

## 3. Cele 6 tool-uri

| Tool | Cerere HTTP | Parametri | Adnotări MCP |
|---|---|---|---|
| `list_books` | `GET /books` | `house?` | doar citire, idempotent |
| `get_book` | `GET /books/{id}` | `book_id`, `house?` | doar citire, idempotent |
| `create_book` | `POST /books` | `title`, `author`, `isbn?`, `house?`, `priority?` | scriere |
| `replace_book` | `PUT /books/{id}` | `book_id`, `title`, `author`, `isbn?`, `house?`, `priority?` | idempotent |
| `update_book` | `PATCH /books/{id}` | `book_id`, `title?`, `author?`, `isbn?`, `house?`, `priority?` (cel puțin un câmp) | scriere |
| `delete_book` | `DELETE /books/{id}` | `book_id`, `house?`, `priority?` | distructiv (ștergere logică) |

Reguli de validare, aplicate local, înainte de cerere:
- `house` trebuie să fie `house-1` sau `house-2`; dacă lipsește, se folosește `DEFAULT_HOUSE`.
- `book_id` are exact 24 de caractere hexazecimale (format MongoDB).
- `priority` este `high` sau `normal`.
- `title` și `author` nu pot fi goale sau doar spații.
- `replace_book` înlocuiește `title` și `author`; dacă `isbn` lipsește, API-ul păstrează ISBN-ul anterior al cărții.

Adnotările (`readOnlyHint`, `idempotentHint`, `destructiveHint`) îi spun clientului MCP ce tool-uri sunt sigure. Un client poate cere confirmare doar pentru `delete_book`.

Răspunsurile sunt JSON-ul Books API-ului, nemodificat. Forme observate pe gateway-ul real:
- `create_book` / `get_book` / `update_book`: obiectul cărții, cu `_id`, `id`, `title`, `author`, `isbn`, `createdAt`, `updatedAt`;
- `list_books`: `{"books": [ ... ]}`;
- `delete_book`: `{"deleted": true, "id": "..."}`.

## 4. Cum a fost construit, pas cu pas

Fiecare pas a fost făcut test-first (testul scris și văzut picând, apoi codul).

1. **Proiectul `uv`** (`pyproject.toml`): dependențe `fastmcp`, `httpx`, `python-dotenv`; `pytest` și `pytest-asyncio` în grupul `dev`. `fastmcp` e fixat sub 3, pentru că cerința a fost versiunea 2 (versiunile noi pot schimba API-ul).
2. **Erori și validare** (`errors.py`, `validation.py`): intrările greșite sunt oprite local, cu mesaje în limba utilizatorului, fără să se consume o cerere către cloud.
3. **Configurare** (`config.py`): cheia vine doar din mediu sau din `mcp-server/.env`. Valorile din mediu au prioritate peste fișier. Cheia nu apare în `repr()` și nu se loghează.
4. **Client HTTP** (`books_client.py`): un singur `httpx.AsyncClient` refolosit; headerele `X-API-Key` și `Accept: application/json` sunt puse o dată, iar `X-Data-House` și `X-Priority` la fiecare cerere. Statusurile `401`, `404`, `400`, timeout-ul, căderea rețelei și un corp care nu e JSON devin `BooksApiError` cu mesaj clar.
5. **Serverul MCP** (`server.py`): fiecare tool e o funcție `async` decorată cu `@mcp.tool`. Docstring-ul devine descrierea văzută de model, iar tipurile parametrilor devin schema JSON. `BooksApiError` este convertit în `ToolError`, deoarece FastMCP trimite clientului mesajul unui `ToolError` exact cum e scris, în timp ce alte excepții pot fi mascate.
6. **Teste**: modulele se testează cu `httpx.MockTransport` (fără rețea), iar serverul cu `fastmcp.Client` în memorie, adică prin protocolul MCP real, fără subproces.
7. **Demonstrație** (`demo.py`): pornește `server.py` ca subproces stdio, exact cum o face Claude Code, și apelează tool-urile pe cloud.

De ce tool-uri scrise manual și nu `FastMCP.from_openapi(...)`: generarea automată din `/openapi.json` ar fi mai scurtă, dar nu ar controla headerul `X-Data-House` pe fiecare apel și nici mesajele de eroare. Aici fiecare tool primește `house`, ceea ce permite demonstrarea sincronizării între house-uri.

## 5. Configurare

Copiază `.env.example` în `.env` (acesta nu intră în git) și completează cheia:

```
LAB_API_KEY=<cheia gateway-ului>
BOOKS_API_URL=http://ab708d2c2062d4f9691a266315ec16e2-5bf07ed2ad6919a6.elb.eu-central-1.amazonaws.com
DEFAULT_HOUSE=house-1
```

| Variabilă | Obligatoriu | Implicit | Descriere |
|---|---|---|---|
| `LAB_API_KEY` | da | - | trimisă ca `X-API-Key` |
| `BOOKS_API_URL` | nu | gateway-ul din AWS | doar `http://host[:port]`, fără cale: nu pune `/docs/` (serverul refuză să pornească) |
| `DEFAULT_HOUSE` | nu | `house-1` | house-ul folosit când un apel nu specifică `house` |

De unde vine cheia: este valoarea dată la instalarea chart-ului Helm (`--set-string security.apiKey=...`). În pipeline-ul CI/CD ajunge din secretul GitHub Actions `LAB_API_KEY`. Dacă lipsește la pornire, serverul se oprește cu `Configurare invalida: LAB_API_KEY lipseste ...`, fără stack trace.

Variabilele din mediul shell-ului au prioritate peste `.env`. `demo.py` transmite serverului `LAB_API_KEY`, `BOOKS_API_URL` și `DEFAULT_HOUSE` din mediu, deci merge și cu cheia ținută doar în shell.

Secretul nu se pune în cod, în loguri sau în git. `mcp-server/.env` este în `.gitignore`.

## 6. Rulare și teste

Din folderul `mcp-server`:

```powershell
uv sync
uv run pytest -v
uv run python demo.py
```

`demo.py` face, pe cloud, în această ordine: listează tool-urile, creează o carte în `house-1`, o citește din `house-2` (reîncearcă până la 15 s, pentru că sincronizarea e asincronă), o modifică, listează `house-1`, o șterge și verifică eroarea pentru un ID inexistent. Fiecare apel își afișează durata și semnalează dacă depășește 2 s.

Rezultat observat la o rulare (o singură măsurătoare, de la un laptop către eu-central-1): creare 0,30 s; citire din house-2 0,07 s; modificare, listare și ștergere 0,06 s fiecare.

## 7. Înregistrare în Claude Code

Comanda se rulează din Git Bash. În PowerShell, separatorul `--` nu ajunge la CLI și apare eroarea `unknown option '--project'`.

```bash
claude mcp add books-api --scope local -- uv run --project D:/utm/anu4/pad/laboratoare_PAD/mcp-server python D:/utm/anu4/pad/laboratoare_PAD/mcp-server/server.py
claude mcp list
```

`--scope local` păstrează înregistrarea doar pentru acest proiect și pentru utilizatorul curent (în `~/.claude.json`), fără să modifice repo-ul. Rezultat așteptat la `claude mcp list`: `books-api: ... - ✔ Connected`.

După înregistrare, tool-urile apar ca `mcp__books-api__list_books` etc. într-o sesiune nouă sau după `/mcp` (reconectare). Serverul citește singur `mcp-server/.env`, deci cheia nu apare în configurația Claude Code.

Exemple de cereri către model:
- „Listează cărțile din house-2."
- „Creează cartea «Dune» de Frank Herbert în house-1, apoi verifică dacă apare în house-2."
- „Schimbă titlul cărții cu ID-ul `<id>` în «Dune Messiah»."
- „Șterge cartea `<id>` din house-1." (e marcat distructiv; clientul poate cere confirmare)

## 8. Erori

| Situație | Mesaj primit de model |
|---|---|
| cheie lipsă sau greșită (`401`) | `API key lipsa sau invalida (verifica LAB_API_KEY)` |
| carte inexistentă (`404`) | `Cartea nu exista in house-1` |
| date respinse de API (`400`) | `Cerere invalida: <mesajul API-ului>` |
| alt status | `Gateway-ul a raspuns <cod>` |
| timeout (10 s) | `Gateway-ul nu a raspuns la timp` |
| rețea căzută | `Nu pot contacta gateway-ul` |
| corp care nu e JSON | `Raspuns invalid de la gateway: nu e JSON` |
| `house`, `priority`, `book_id`, text gol | mesaj de validare, fără cerere HTTP |

Scrierile nu se reîncearcă automat: `POST` nu e idempotent și o a doua încercare ar crea un duplicat.

## 9. Depanare

- **`Configurare invalida: LAB_API_KEY lipseste`**: creează `mcp-server/.env` (secțiunea 5). Verifică numele fișierului: Notepad poate salva `.env.txt`.
- **`Configurare invalida: BOOKS_API_URL ...`**: URL-ul trebuie să fie doar `http://host[:port]`. URL-ul Swagger (`.../docs/`) nu e baza API-ului: scoate `/docs/`.
- **`API key lipsa sau invalida`**: cheia din `.env` nu e cea instalată pe cluster. Dacă ai redeployat cu altă cheie, actualizează `.env`.
- **`Cartea nu exista in house-2` imediat după creare în house-1**: sincronizarea trece prin RabbitMQ și e asincronă. Reîncearcă după o secundă; `demo.py` face asta singur.
- **Tool-urile nu apar în Claude Code**: rulează `/mcp` sau pornește o sesiune nouă; verifică cu `claude mcp list` că `books-api` e conectat.
- **Cloud-ul nu răspunde**: dacă infrastructura AWS a fost oprită (`scripts/down.sh`), URL-ul din `.env` nu mai e valid; folosește URL-ul noului load balancer în `BOOKS_API_URL`.

## 10. Atribute de calitate (ISO/IEC 25010:2023)

| Atribut | Țintă | Dovadă |
|---|---|---|
| Adecvare funcțională | toate cele 6 operații funcționează | 73 de teste automate; `demo.py` pe cloud |
| Eficiența performanței | apel de tool sub 2 s | `demo.py` afișează durata fiecărui apel (0,06-0,30 s într-o rulare) |
| Compatibilitate | contractul din `/openapi.json`; versiune fixată | `fastmcp>=2.14,<3`; forme de răspuns observate pe gateway |
| Capacitate de interacțiune | erori care spun ce s-a întâmplat | tabelul din secțiunea 8, testat |
| Fiabilitate | timeout explicit, fără retry pe scrieri | teste pe timeout și pe rețea căzută |
| Securitate | cheia doar în mediu/`.env` | `.env` ignorat de git; cheia nu apare în `repr` |
| Mentenabilitate | client separat de tool-uri, teste pe fiecare modul | structura din secțiunea 2 |
| Flexibilitate | configurare doar prin env | URL, cheie și house implicit se schimbă fără cod |
| Siguranță | n/a pentru bani sau stoc | ștergerea e logică și marcată `destructiveHint`; demo-ul șterge doar cartea creată de el |
