# Laborator: API Gateway, MongoDB, sincronizare și scalare

Ghidul descrie cum pornești laboratorul în Minikube și cum demonstrezi cerințele prin Swagger UI, Postman și `kubectl`.

## 1. Arhitectură

Fiecare **nod de date** este o pereche formată dintr-un API Node.js și o instanță MongoDB separată. „Nod de date” este doar numele folosit în acest laborator pentru perechea API–MongoDB.

```mermaid
flowchart LR
    C[Postman / Swagger UI] --> G[Nginx Gateway]
    G -->|X-Data-House: house-1| S1[Kubernetes Service api-house-1]
    G -->|X-Data-House: house-2| S2[Kubernetes Service api-house-2]
    S1 --> A1[API replicas]
    S2 --> A2[API replicas]
    A1 --> M1[(MongoDB house-1)]
    A2 --> M2[(MongoDB house-2)]
    A1 --> R[(Redis cache)]
    A2 --> R
    A1 --> Q[RabbitMQ]
    A2 --> Q
    Q --> Y[Sync service]
    Y --> M1
    Y --> M2
    Y --> R
```

**Rutarea și load balancing-ul au roluri diferite:** Nginx verifică `X-API-Key` și alege house-ul după `X-Data-House`. Apoi Service-ul Kubernetes distribuie conexiunile între replicile API ale house-ului ales. În această configurație nu se face round-robin între bazele house-urilor. Distribuirea Kubernetes nu promite o secvență strictă de tipul pod 1, pod 2, pod 3.

Bazele MongoDB sunt independente. Serviciul de sincronizare copiază modificările între ele; fiecare house are o bază proprie. Nu se folosește sharding sau MongoDB Replica Set.

## 2. Pornire inițială

Ai nevoie de `minikube`, `kubectl`, `helm` și Docker. Generează o cheie locală o singură dată:

```bash
openssl rand -hex 32
```

Copiază rezultatul în `~/.zshrc`, apoi încarcă variabila:

```bash
export LAB_API_KEY='valoarea-generata'
source ~/.zshrc
```

Pentru o singură sesiune, poți folosi `export LAB_API_KEY='valoarea-generata'` doar în terminalul curent. Chart-ul nu are cheie implicită.

Din directorul proiectului, pornește Minikube, construiește imaginile și instalează chart-ul:

```bash
minikube start
minikube image build -t pad-api:0.1.0 ./api
minikube image build -t pad-sync:0.1.0 ./sync-service
helm upgrade --install laborator ./charts/laborator \
  --namespace laborator --create-namespace \
  --set-string security.apiKey="$LAB_API_KEY"
kubectl get pods -n laborator -w
```

Așteaptă ca podurile să fie `Running` și `Ready`. Pentru gateway, pornește port-forward-ul într-un al doilea terminal și lasă-l activ:

```bash
kubectl port-forward -n laborator service/gateway 8080:80
```

Gateway-ul este disponibil la `http://localhost:8080`. Pentru instalările ulterioare, transmite din nou cheia la `helm upgrade`:

```bash
helm upgrade laborator ./charts/laborator -n laborator \
  --set-string security.apiKey="$LAB_API_KEY"
```

Dacă ai schimbat configurația Nginx în chart, repornește gateway-ul după upgrade ca să reîncarce ConfigMap-ul:

```bash
kubectl rollout restart deployment/gateway -n laborator
kubectl rollout status deployment/gateway -n laborator
```

## 3. Demonstrarea API Gateway-ului și a API key-ului

Verificarea cheii se face în Nginx. Cheia ajunge din variabila `LAB_API_KEY` în Helm prin `--set-string security.apiKey=...`; chart-ul o pune într-un Secret Kubernetes, pe care Nginx îl montează. Nginx compară headerul primit cu cheia din Secret. La succes, rutează cererea după `X-Data-House` și elimină `X-API-Key` înainte să trimită cererea API-ului.

În [gateway.yaml](charts/laborator/templates/gateway.yaml) este configurată verificarea/rutarea; [secret.yaml](charts/laborator/templates/secret.yaml) definește secretul și regula de comparare.

Din Postman sau terminal, demonstrează respingerea unei cereri fără cheie:

```bash
curl -i http://localhost:8080/books \
  -H 'X-Data-House: house-1'
```

Răspunsul așteptat este `401 Unauthorized`. Cu cheia corectă, cererea ajunge la API:

```bash
curl -i http://localhost:8080/books \
  -H "X-API-Key: $LAB_API_KEY" \
  -H 'X-Data-House: house-1' \
  -H 'Accept: application/json'
```

`X-API-Key` este o cheie comună pentru house-uri. API-urile nu o verifică separat; accesul clientului trece prin gateway. Serviciile API sunt interne clusterului, dar cineva cu acces la cluster le poate apela direct și ocoli gateway-ul. Secret-urile Kubernetes și istoricul Helm trebuie protejate prin acces RBAC adecvat.

## 4. Swagger UI și Postman

Deschide `http://localhost:8080/docs/`. Ruta `/docs` redirecționează la `/docs/`, iar interfața și specificația OpenAPI sunt accesibile fără cheie pentru a se putea încărca în browser. Operațiile CRUD rămân protejate.

În Swagger UI:

1. Apasă **Authorize**.
2. La `ApiKeyAuth`, introdu valoarea reală a lui `LAB_API_KEY` — fără prefixul `Bearer`.
3. La `DataHouse`, introdu `house-1` sau `house-2`.
4. Apasă **Authorize**, apoi **Close**. Alege o operație, apasă **Try it out**, apoi **Execute**.

Specificația brută este la `http://localhost:8080/openapi.json` și se poate importa în Postman. Pentru cereri directe în Postman, folosește URL-ul `http://localhost:8080` și adaugă headerele:

| Header | Valoare |
| --- | --- |
| `X-API-Key` | valoarea reală din `LAB_API_KEY` |
| `X-Data-House` | `house-1` sau `house-2` |
| `Accept` | `application/json` sau `application/xml` |

Postman nu preia automat variabila din `~/.zshrc`; introdu cheia în valoarea headerului sau într-o variabilă locală Postman. Nu include cheia reală într-o colecție partajată.

## 5. Operațiile CRUD

Resursa demonstrativă este `books`. Rutele descriu resurse, iar operația este indicată de metoda HTTP.

| Metodă | Rută | Descriere |
| --- | --- | --- |
| `GET` | `/books` | Listează cărțile |
| `GET` | `/books/:id` | Citește o carte |
| `POST` | `/books` | Creează o carte |
| `PUT` | `/books/:id` | Creează sau înlocuiește cartea cu ID-ul indicat |
| `PATCH` | `/books/:id` | Modifică parțial o carte existentă |
| `DELETE` | `/books/:id` | Marchează cartea ca ștearsă și propagă tombstone-ul |

Pentru `POST`, selectează **Body → raw → JSON** și trimite `Content-Type: application/json`:

```json
{
  "title": "Dune",
  "author": "Frank Herbert",
  "isbn": "9780441172719"
}
```

Pentru XML, folosește `Content-Type: application/xml` și body-ul:

```xml
<book><title>Dune</title><author>Frank Herbert</author><isbn>9780441172719</isbn></book>
```

Headerul `Accept` selectează formatul răspunsului. API-ul răspunde cu `415` pentru un `Content-Type` neacceptat și cu `406` pentru un `Accept` neacceptat. Pentru prioritate, trimite `X-Priority: high`; valoarea implicită este `normal`.

## 6. Sincronizarea datelor și rolul RabbitMQ

Sincronizarea are loc atunci când o modificare trece prin API. De exemplu, la crearea unei cărți:

1. API-ul `house-1` salvează cartea în MongoDB-ul lui.
2. API-ul trimite în RabbitMQ un mesaj care descrie schimbarea: ID-ul cărții, datele ei și house-ul de origine.
3. Serviciul de sincronizare citește mesajul din coadă și aplică aceeași schimbare în bazele tuturor house-urilor.
4. Serviciul invalidează cache-ul Redis pentru cartea modificată.

La modificare și ștergere se trimite tot un mesaj. Ștergerea se propagă ca marcaj de ștergere, ca toate bazele să o poată primi.

**RabbitMQ este intermediarul de mesaje, nu o bază de date.** API-ul pune schimbarea în coadă, iar serviciul de sincronizare o preia când poate. Astfel API-ul nu trebuie să apeleze fiecare bază direct; dacă serviciul de sincronizare este temporar ocupat, mesajul așteaptă în coadă. RabbitMQ păstrează mesajele până când consumatorul confirmă procesarea și permite prioritizarea cererilor `high` față de cele `normal`.

Sincronizarea este asincronă: bazele pot diferi câteva momente până când mesajul este procesat. La modificări concurente câștigă versiunea mai nouă; la egalitate se folosește ID-ul house-ului ca departajare.

**Important:** dacă inserezi sau modifici un document direct în MongoDB prin Compass sau `mongosh`, API-ul și RabbitMQ nu află despre schimbare, deci celelalte baze nu se sincronizează. Pentru laborator, folosește API-ul sau scriptul de populare de mai jos.

### Popularea și demonstrarea sincronizării

MongoDB folosește colecții, nu tabele. Scriptul [seed.sh](scripts/seed.sh) scrie cinci documente în colecția `books` prin API-ul `house-1`. ID-urile fixe și `PUT` fac scriptul repetabil:

```bash
sh scripts/seed.sh http://localhost:8080
```

Scriptul folosește `LAB_API_KEY` dacă este exportată. Pentru a testa alt house, poți seta `DATA_HOUSE_ID=house-2`.

Pentru a demonstra sincronizarea în Postman:

1. Creează sau modifică o carte prin `house-1` (`X-Data-House: house-1`).
2. Citește același ID prin `house-2` (`X-Data-House: house-2`).
3. Dacă mesajul încă așteaptă în coadă, repetă citirea după câteva secunde.

## 7. Demonstrarea cache-ului Redis

### Cum lucrează cache-ul

MongoDB rămâne sursa oficială a datelor. Redis păstrează temporar răspunsurile la citirile frecvente, ca API-ul să nu citească de fiecare dată din MongoDB. API-ul folosește modelul **cache-aside**:

1. La un `GET /books` sau `GET /books/:id`, API-ul caută mai întâi cheia corespunzătoare în Redis.
2. Dacă cheia există (**cache hit**), API-ul returnează valoarea din Redis.
3. Dacă nu există (**cache miss**), API-ul citește MongoDB, returnează rezultatul și îl salvează în Redis cu un TTL.
4. Când TTL-ul expiră, Redis elimină automat valoarea. Următoarea cerere recitește MongoDB și umple din nou cache-ul.

Cheile includ ID-ul house-ului, astfel încât un house să nu folosească din greșeală cache-ul altuia: `house-1:books:list` pentru listă și `house-1:books:<id>` pentru o carte. Cache-ul listei are TTL de `30` secunde, iar cache-ul unei cărți are TTL de `60` secunde.

La `POST`, `PUT`, `PATCH` sau `DELETE`, API-ul modifică MongoDB și șterge cheia cărții și cheia listei din cache-ul local. Mesajul RabbitMQ propagă modificarea; serviciul de sincronizare actualizează celelalte MongoDB-uri și invalidează cheile lor Redis. Astfel, următoarea citire reîncarcă datele actualizate din baza respectivă. Pentru că sincronizarea este asincronă, alt house poate servi pentru scurt timp o valoare veche până când primește mesajul și invalidează cache-ul.

API-ul indică folosirea cache-ului în headerul de răspuns `X-Cache`: `MISS` înseamnă că a citit din MongoDB și a pus rezultatul în Redis; `HIT` înseamnă că a returnat rezultatul din Redis. Headerul este adăugat pentru demonstrația de laborator.

Dacă ai deja clusterul pornit, reconstruiește imaginea API și repornește podurile ca să încarce headerul de diagnostic:

```bash
minikube image build -t pad-api:0.1.0 ./api
kubectl rollout restart deployment/api-house-1 deployment/api-house-2 -n laborator
kubectl rollout status deployment/api-house-1 -n laborator
kubectl rollout status deployment/api-house-2 -n laborator
```

În Postman, fă de două ori la rând `GET /books/000000000000000000000001` prin `house-1`. Prima cerere ar trebui să aibă `X-Cache: MISS`, iar a doua `X-Cache: HIT`. Pentru a repeta demonstrația de la zero, șterge mai întâi cheia din Redis:

```bash
kubectl exec -n laborator deployment/redis -- \
  redis-cli DEL 'house-1:books:000000000000000000000001'
```

Poți verifica existența și timpul rămas până la expirare (TTL):

```bash
kubectl exec -n laborator deployment/redis -- \
  redis-cli EXISTS 'house-1:books:000000000000000000000001'
kubectl exec -n laborator deployment/redis -- \
  redis-cli TTL 'house-1:books:000000000000000000000001'
```

`EXISTS` ar trebui să întoarcă `1`, iar `TTL` un număr pozitiv de secunde, de maximum `60`. Lista de cărți folosește cheia `house-1:books:list` cu TTL de maximum `30` de secunde.

Pentru a demonstra invalidarea, fă `GET` pe o carte ca să obții `X-Cache: HIT`, apoi modific-o prin `PUT` sau `PATCH`. Cheia ei și cheia listei din house-ul sursă sunt șterse. După sincronizare, cache-ul este invalidat și în celelalte house-uri. Următorul GET va întoarce `X-Cache: MISS`.

### Modificarea TTL-ului

TTL-urile sunt în secunde și sunt definite în codul API: lista în [api/src/index.js](api/src/index.js) folosește `EX: 30`, iar o carte individuală folosește `EX: 60`. Schimbă aceste numere cu durata dorită. TTL-ul expiră doar copia din Redis; documentele originale rămân în MongoDB. Valorile se aplică tuturor house-urilor, deoarece folosesc aceeași imagine API.

După modificarea codului, reconstruiește imaginea și repornește podurile API:

```bash
minikube image build -t pad-api:0.1.0 ./api
kubectl rollout restart deployment/api-house-1 deployment/api-house-2 -n laborator
kubectl rollout status deployment/api-house-1 -n laborator
kubectl rollout status deployment/api-house-2 -n laborator
```

## 8. Demonstrarea priorității

Trimite cereri CRUD cu `X-Priority: normal`, apoi cu `X-Priority: high`. API-ul mapează valorile la prioritățile RabbitMQ `5` și `10`; coada `sync.events` este declarată cu prioritate maximă `10`, iar sync service consumă un mesaj pe rând.

Poți demonstra configurarea cozii cu:

```bash
kubectl exec -n laborator rabbitmq-0 -- \
  rabbitmqctl list_queues name arguments
```

Prioritatea schimbă ordinea mesajelor care așteaptă în coadă; nu întrerupe un mesaj deja procesat.

## 9. Scalarea replicilor API și verificarea load balancing-ului

Pentru a testa load balancing-ul **în interiorul unui house**, scalează API-ul la trei poduri. Acest lucru nu creează baze MongoDB noi: replicile acelui API folosesc aceeași bază a house-ului.

Codul API adaugă headerul de diagnostic `X-API-Pod`, care identifică podul ce a răspuns. După modificarea codului, reconstruiește imaginea și aplică scalarea:

```bash
minikube image build -t pad-api:0.1.0 ./api
helm upgrade laborator ./charts/laborator -n laborator \
  --reuse-values --set api.replicas=3 \
  --set-string security.apiKey="$LAB_API_KEY"
kubectl rollout restart deployment/api-house-1 deployment/api-house-2 -n laborator
kubectl rollout status deployment/api-house-1 -n laborator
kubectl rollout status deployment/api-house-2 -n laborator
```

Verifică faptul că Service-ul `api-house-1` are trei endpointuri:

```bash
kubectl get endpointslices -n laborator \
  -l kubernetes.io/service-name=api-house-1
```

Apoi repetă cereri prin gateway și urmărește răspunsul `X-API-Pod`:

```bash
i=1
while [ "$i" -le 20 ]; do
  curl -sS -D - -o /dev/null \
    -H "X-API-Key: $LAB_API_KEY" \
    -H 'X-Data-House: house-1' \
    -H 'Accept: application/json' \
    http://localhost:8080/books | grep -i '^X-API-Pod:'
  i=$((i + 1))
done
```

Valori `X-API-Pod` diferite arată că cererile au ajuns la poduri API diferite. Nginx selectează `house-1`; distribuirea între podurile acelui house este făcută de Service-ul Kubernetes și nu este garantată într-o ordine fixă.

## 10. Adăugarea unui nod API–MongoDB nou

Pentru o bază nouă, adaugă un ID DNS valid în `dataHouses` din [values.yaml](charts/laborator/values.yaml):

```yaml
dataHouses:
  - id: house-1
  - id: house-2
  - id: house-3
```

Aplică chart-ul cu cheia:

```bash
helm upgrade laborator ./charts/laborator -n laborator \
  --set api.replicas=3 \
  --set-string security.apiKey="$LAB_API_KEY"
kubectl get pods -n laborator -w
kubectl get pvc -n laborator
```

În exemplu, `api.replicas=3` păstrează scalarea din secțiunea anterioară. Dacă nu ai scalat API-urile, elimină acea opțiune sau setează valoarea dorită în `values.yaml`.

Helm generează pentru `house-3` un Deployment și Service API, plus un StatefulSet MongoDB cu volum persistent. Actualizează și ruta Nginx și lista de ținte a sync service-ului. Serviciile sunt create asincron de Kubernetes; așteaptă până devin `Ready`. Toate house-urile folosesc aceeași imagine API.

## 11. Apelarea directă a unui API

Pentru a demonstra diferența dintre accesul prin gateway și accesul intern direct, poți face port-forward către API:

```bash
kubectl port-forward -n laborator service/api-house-1 3001:3000
```

Apoi apelează `http://localhost:3001/books`. Nu ai nevoie de `X-API-Key` sau `X-Data-House`: cererea ocolește Nginx, iar API-ul nu verifică cheia separat. Acesta este un exemplu pentru laborator și necesită acces la cluster; fluxul normal al clientului este prin gateway.

## Securitate și limitări

- Pentru laborator se folosește `kubectl port-forward` către `localhost`. Nu expune API-ul prin HTTP pe o rețea publică; cheia din header are nevoie de HTTPS/TLS în tranzit.
- `~/.zshrc` păstrează cheia în text simplu. Nu comite cheia în Git și nu partaja capturi sau colecții Postman care o conțin.
- Kubernetes Secret și valorile release-ului Helm trebuie protejate prin RBAC; Secret-urile Kubernetes nu sunt un manager de secrete.
- Baza este câte o instanță MongoDB standalone per house. Nu există failover nativ MongoDB Replica Set.
- `helm uninstall laborator -n laborator` elimină release-ul, dar PVC-urile pot rămâne; ștergerea lor elimină datele persistente.

## Lab 4: Rulare pe AWS EKS

Infrastructura din `infra/` (Terraform) creează un VPC, un cluster EKS cu 2 noduri `c7i-flex.large` și registrele ECR `pad-api` și `pad-sync`. Gateway-ul Nginx este expus printr-un Network Load Balancer public, creat de Kubernetes din `charts/laborator/values-aws.yaml`.

Ai nevoie de `terraform`, AWS CLI configurat (`aws configure`), `kubectl`, `helm` și Docker Desktop pornit.

### Varianta rapidă: `up.sh` și `down.sh`

După ce ai setat cheia API (pasul 1), toată pornirea și oprirea se face cu câte o comandă:

```bash
./scripts/up.sh      # terraform apply, kubeconfig, imagini în ECR, helm upgrade --install, adresa aplicației
./scripts/down.sh    # helm uninstall, ștergerea PVC-urilor, terraform destroy, verificarea resturilor
```

Ambele scripturi transmit argumentele mai departe la Terraform, de exemplu `./scripts/up.sh -auto-approve`. Scripturile folosesc explicit contextul `pad-eks`, deci nu ating clusterul Minikube. Pașii 2–7 de mai jos descriu ce fac scripturile, pentru rulare manuală sau depanare.

### 1. Cheia API

Generează cheia o singură dată și păstreaz-o în `~/.zshrc`, ca să rămână aceeași după fiecare repornire a infrastructurii:

```bash
echo "export LAB_API_KEY='$(openssl rand -hex 32)'" >> ~/.zshrc
source ~/.zshrc
echo ${#LAB_API_KEY}   # trebuie să afișeze 64
```

Pentru o singură sesiune de terminal ajunge `export LAB_API_KEY='valoarea-generata'`.

### 2. Crearea infrastructurii

```bash
terraform -chdir=infra init
terraform -chdir=infra apply
```

Crearea clusterului durează aproximativ 15 minute.

### 3. Configurarea kubectl (kubeconfig)

Numele clusterului conține un sufix aleator, deci după fiecare `destroy` și `apply` clusterul are alt nume. Cu `--alias`, contextul din `~/.kube/config` rămâne mereu `pad-eks`, iar comanda suprascrie intrarea veche:

```bash
aws eks update-kubeconfig \
  --region "$(terraform -chdir=infra output -raw region)" \
  --name "$(terraform -chdir=infra output -raw cluster_name)" \
  --alias pad-eks

kubectl config use-context pad-eks
kubectl get nodes   # 2 noduri Ready
```

Revenirea la Minikube se face cu `kubectl config use-context minikube`. Contextele existente se văd cu `kubectl config get-contexts`; o intrare rămasă de la un cluster șters se elimină cu `kubectl config delete-context <nume>`.

### 4. Construirea și publicarea imaginilor în ECR

Registrele ECR sunt șterse la `terraform destroy`, deci imaginile se publică din nou după fiecare `apply`. Imaginile se construiesc pentru `linux/amd64`, arhitectura nodurilor EKS; fără `--platform`, un Mac cu Apple Silicon produce imagini ARM, iar podurile pornesc cu `exec format error`.

```bash
export REGISTRY=$(terraform -chdir=infra output -raw ecr_registry)
export TAG=$(git rev-parse --short HEAD)

aws ecr get-login-password --region eu-central-1 \
  | docker login --username AWS --password-stdin "$REGISTRY"

docker buildx build --platform linux/amd64 -t "$REGISTRY/pad-api:$TAG"  --push ./api
docker buildx build --platform linux/amd64 -t "$REGISTRY/pad-sync:$TAG" --push ./sync-service
```

Rulează pașii 4 și 5 în același terminal: dacă `REGISTRY` sau `TAG` sunt goale, imaginea devine `/pad-api:` și podurile ajung în `InvalidImageName`. Folosește un tag nou pentru fiecare build; chart-ul folosește `IfNotPresent`, deci același tag nu forțează descărcarea imaginii noi.

### 5. Instalarea aplicației cu Helm

`helm upgrade --install` instalează release-ul dacă nu există și îl actualizează dacă există, deci aceeași comandă merge și la prima instalare, și la actualizări:

```bash
helm upgrade --install laborator ./charts/laborator \
  --namespace laborator --create-namespace \
  -f ./charts/laborator/values-aws.yaml \
  --set-string api.image="$REGISTRY/pad-api:$TAG" \
  --set-string sync.image="$REGISTRY/pad-sync:$TAG" \
  --set-string security.apiKey="$LAB_API_KEY"

kubectl get pods -n laborator -w
```

`values-aws.yaml` face gateway-ul `LoadBalancer` și creează StorageClass-ul implicit `gp3`, fără de care PVC-urile MongoDB și RabbitMQ rămân `Pending`. În comenzile cu `\`, backslash-ul trebuie să fie ultimul caracter de pe linie; un spațiu după el întrerupe comanda.

### 6. Accesarea aplicației

```bash
export GW=http://$(kubectl get svc gateway -n laborator \
  -o jsonpath='{.status.loadBalancer.ingress[0].hostname}')
echo "$GW/docs/"

curl "$GW/healthz"
curl -i "$GW/books" -H "X-API-Key: $LAB_API_KEY" -H "X-Data-House: house-1"
./scripts/seed.sh "$GW"
```

După ce apare adresa, Load Balancer-ul poate avea nevoie de 1–3 minute până răspunde. Adresa este doar HTTP: dacă browserul trece automat pe `https://`, pagina se încarcă la nesfârșit. Swagger se deschide fără cheie; cheia se introduce doar la apelarea endpoint-urilor.

Load Balancer-ul este public. Pentru a limita accesul la anumite IP-uri, adaugă `--set 'gateway.loadBalancerSourceRanges={1.2.3.4/32}'` la `helm upgrade`.

### 7. Oprirea infrastructurii

`terraform destroy` șterge doar resursele create de Terraform:

| Șters de `terraform destroy` | Creat de Kubernetes: **nu** este șters de Terraform |
|---|---|
| VPC, subnet-uri, NAT Gateway, Elastic IP | Network Load Balancer-ul gateway-ului (`Service` de tip `LoadBalancer`) |
| Cluster EKS, noduri, add-on-uri, roluri IAM | Volumele EBS ale MongoDB și RabbitMQ (PVC-uri) |
| Registrele ECR, inclusiv imaginile | |
| Log group-ul CloudWatch, cheia KMS | |

Resursele din coloana a doua trebuie șterse din Kubernetes **înainte** de `destroy`, cât timp clusterul există. Altfel rămân facturate, iar Load Balancer-ul blochează ștergerea VPC-ului și `destroy` se oprește cu eroare. `helm uninstall` nu șterge PVC-urile unui StatefulSet, de aceea se șterg separat:

```bash
helm uninstall laborator -n laborator
kubectl delete pvc --all -n laborator
kubectl get svc,pvc -n laborator    # așteaptă până nu mai rămâne nimic
terraform -chdir=infra destroy
```

Verificare după `destroy`: fiecare comandă trebuie să afișeze `[]`.

```bash
aws ec2 describe-volumes --region eu-central-1 \
  --filters Name=status,Values=available --query 'Volumes[].VolumeId'
aws elbv2 describe-load-balancers --region eu-central-1 \
  --query 'LoadBalancers[].LoadBalancerName'
aws eks list-clusters --region eu-central-1 --query 'clusters'
```

Dacă a rămas ceva, șterge-l din AWS Console (EC2 → Volumes, respectiv EC2 → Load Balancers). Dacă `destroy` s-a oprit din cauza Load Balancer-ului, șterge-l din consolă și rulează din nou `terraform -chdir=infra destroy`.

Alte resurse care nu dispar imediat sau nu țin de Terraform:

- Cheia KMS a clusterului intră în *pending deletion* și este ștearsă automat după perioada de așteptare.
- Utilizatorul IAM și access key-urile folosite de AWS CLI sunt create manual și rămân.
- Fișierele `infra/terraform.tfstate` și intrarea `pad-eks` din `~/.kube/config` rămân local; intrarea se actualizează la următorul `update-kubeconfig`.

În Billing → Bills, costurile apar cu o întârziere de câteva ore; verifică a doua zi că nu mai apar costuri noi.

La repornire, reiei pașii 2–5. Cheia API rămâne aceeași, din `~/.zshrc`.

### 8. CI/CD cu GitHub Actions

Workflow-ul `.github/workflows/ci-cd.yml` rulează la fiecare push (în afară de modificările care ating doar fișiere `.md`) și la pull request-urile către `lab4`:

| Job | Când rulează | Ce face |
|---|---|---|
| **Unit tests** | mereu | `npm test` pentru `api` și `sync-service`, cu MongoDB, Redis și RabbitMQ înlocuite de obiecte în memorie |
| **Helm lint + Terraform validate** | mereu | verifică chart-ul (valori Minikube și AWS) și configurația Terraform |
| **Smoke test (kind)** | după primele două | pornește un cluster Kubernetes temporar pe runner, instalează chart-ul și rulează `scripts/smoke.sh` prin gateway |
| **Deploy to EKS** | doar pe `lab4`, după smoke test | publică imaginile în ECR, rulează `helm upgrade --install` pe EKS și reia smoke test-ul pe Load Balancer |

`scripts/smoke.sh` verifică `/healthz`, răspunsurile `401` fără cheie și `400` fără `X-Data-House`, apoi creează o carte pe `house-1`, așteaptă să apară pe `house-2` prin sincronizare, o șterge și verifică propagarea ștergerii. Îl poți rula și local:

```bash
./scripts/smoke.sh http://localhost:8080        # Minikube, cu port-forward
./scripts/smoke.sh "$GW"                        # EKS
```

Testele unitare rulează local cu `npm install && npm test` în `api/` sau `sync-service/`.

**Configurare inițială (o singură dată).** GitHub Actions se autentifică în AWS prin OIDC, cu credențiale temporare; nu se salvează access key-uri AWS în GitHub. Terraform creează rolul `pad-github-actions` și îi dă acces de administrator în cluster. Numele rolului este fix, deci ARN-ul rămâne același după fiecare `destroy` și `apply`.

1. După `terraform apply`, afișează ARN-ul rolului:

   ```bash
   terraform -chdir=infra output -raw github_actions_role_arn
   ```

2. În GitHub → Settings → Secrets and variables → Actions:
   - **Variables** → `AWS_ROLE_ARN` = ARN-ul de mai sus;
   - **Secrets** → `LAB_API_KEY` = aceeași valoare ca `$LAB_API_KEY` din `~/.zshrc`. Dacă valorile diferă, fiecare deploy schimbă cheia gateway-ului.

Deploy-ul este permis doar din branch-ul `lab4` al repo-ului configurat în `infra/variables.tf` (`github_repository`, `github_deploy_branch`). Dacă schimbi branch-ul, modifică-l în ambele locuri: în `github_deploy_branch` (urmat de `terraform apply`) și în condiția `if:` a job-ului `deploy` din `ci-cd.yml`. Când infrastructura este oprită, job-ul de deploy nu eșuează: afișează un avertisment și se oprește, iar testele rulează în continuare.

Repo-ul folosește *subject-ul OIDC imutabil* al GitHub, în care owner-ul și repo-ul apar cu ID-uri numerice (`repo:ag234ag@188688219/laboratoare_PAD@1381365833:ref:refs/heads/lab4`). Rolul acceptă atât acest format, cât și pe cel clasic. Dacă folosești alt repo, actualizează `github_oidc_subject_prefix` în `infra/variables.tf` cu valoarea `sub_claim_prefix` afișată de `curl -s https://api.github.com/repos/OWNER/REPO/actions/oidc/customization/sub`, apoi rulează `terraform apply`. Altfel, deploy-ul se oprește cu `Not authorized to perform sts:AssumeRoleWithWebIdentity`.

## Lab 4: Server MCP pentru Books API

Folderul [`mcp-server/`](mcp-server/) conține un server MCP (FastMCP 2.x, Python, transport stdio) care expune Books API-ul din cloud ca 6 tool-uri: `list_books`, `get_book`, `create_book`, `replace_book`, `update_book`, `delete_book`. Fiecare tool primește `house` (`house-1` sau `house-2`), iar scrierile primesc și `priority` (`high` sau `normal`). Documentația completă (arhitectură, pașii de creare, configurare, erori, depanare) este în [`mcp-server/README.md`](mcp-server/README.md).

```mermaid
flowchart LR
    M[Claude / client MCP] <-->|stdio| S[server.py<br/>FastMCP]
    S --> C[books_client.py]
    C -->|X-API-Key, X-Data-House| G[Gateway Nginx, AWS]
    G --> H1[house-1]
    G --> H2[house-2]
```

Pornire rapidă, din `mcp-server/`:

```powershell
Copy-Item .env.example .env   # apoi completează LAB_API_KEY
uv sync
uv run pytest -v
uv run python demo.py
```

`LAB_API_KEY` este aceeași cheie ca la instalarea chart-ului Helm (secțiunea 2) sau ca secretul GitHub Actions din secțiunea CI/CD. Fișierul `.env` nu intră în Git.

Înregistrare în Claude Code, din Git Bash (în PowerShell separatorul `--` nu ajunge la CLI; adaptează căile):

```bash
claude mcp add books-api --scope local -- uv run --project <cale>/mcp-server python <cale>/mcp-server/server.py
```

`demo.py` pornește serverul ca subproces stdio și apelează tool-urile pe cloud: creează o carte în `house-1`, o citește din `house-2` (sincronizarea RabbitMQ), o modifică, o șterge și arată eroarea pentru un ID inexistent.
