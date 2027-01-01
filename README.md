# Passation agent — KServe v0.21.0, LLM distribué sur 3 nœuds L40S

**Mission pour l’agent repreneur :** adapter les manifests GPU au modèle que l’opérateur choisira, contrôler les prérequis, puis démontrer une génération réelle en **TP=2 / PP=3** sur une préproduction autorisée. Ne pas exécuter de déploiement, installer de composants ou modifier des nœuds en production sans accord explicite. Le modèle et la révision de production ne sont pas connus à ce stade.

## État de départ et fichiers à prendre

| Fichier | Rôle |
|---|---|
| [`gpu-pp-preset.yaml`](gpu-pp-preset.yaml) | `LLMInferenceServiceConfig` GPU : image CUDA verrouillée, deux GPU par pod, placement strict, rendez-vous vLLM `mp`, seul le leader expose l’API. |
| [`gpu-llminferenceservice.yaml`](gpu-llminferenceservice.yaml) | `LLMInferenceService` `serving.kserve.io/v1alpha2` à renseigner : namespace, nom, modèle et révision HF. |
| [`kserve-llmisvc-values.yaml`](kserve-llmisvc-values.yaml) | Valeurs Helm de référence du labo, pour une installation LLMISVC dédiée, **pas** un override à appliquer sur une release partagée. |
| [`reference-cpu/`](reference-cpu/) | Derniers manifests CPU, y compris Qwen et OPT, et procédure de vérification du labo. Ne pas les appliquer en production. |

**Validé :** sur Kind Kubernetes **v1.36.4**, KServe **v0.21.0**, LWS **v0.10.0** et vLLM CPU **v0.21.0** ont généré du texte avec OPT-125M puis Qwen2.5-0.5B-Instruct en **TP=1 / PP=3**. Le modèle actif du labo, Qwen, n’a pas été modifié lors de cette passation. Les deux manifests GPU ont passé une admission serveur à blanc sur un cluster KServe v0.21.0 ; **aucun GPU, pilote NVIDIA, NCCL ou réseau physique de production n’a été testé**. L’admission n’est pas une preuve d’inférence distribuée.

## Invariants à conserver

- **Un modèle, un réplica** : `spec.replicas: 1` → un groupe `LeaderWorkerSet`. Avec `pipeline: 3`, KServe met **trois pods** dans ce groupe, leader inclus. Avec `tensor: 2`, le moteur crée **six rangs**, deux par pod. Ne pas renseigner `data`, `dataLocal` ou `expert`. Pas de Ray et pas de scheduler llm-d. Omettre `spec.router` entièrement pour le premier test.
- Placements attendus : **un pod sur chacun des trois nœuds physiques**, avec deux L40S dédiées par pod. Le preset impose l’anti-affinité `kubernetes.io/hostname` et demande `nvidia.com/gpu: 2` sur les deux templates. `--nnodes` vaut **3**, pas 6. Le leader porte l’API, les deux workers sont headless ; le démarrage des workers ne doit pas attendre que l’API du leader soit prête (`LeaderCreated`).
- Stockage : `hf://owner/repo:<commit>` téléchargé par le **storage initializer KServe** dans `/mnt/models` sur un `emptyDir` de chaque pod. **Pas de PVC, de `LocalModelCache`, ni de téléchargement par le moteur** (`HF_HUB_OFFLINE=1`). Même si un pod ne charge qu’un stage, il peut télécharger le **snapshot complet**. Prévoir ce volume disque trois fois, plus les images et les caches de téléchargement.
- Le preset doit rester nommé **`kserve-config-llm-worker-pipeline-parallel`** dans le **même namespace** que le service. Au tag exact, le [contrôleur sélectionne ce nom](https://github.com/kserve/kserve/blob/v0.21.0/pkg/controller/v1alpha2/llmisvc/config_merge.go#L471-L536), mais le [bundle Helm](https://github.com/kserve/kserve/blob/v0.21.0/charts/kserve-runtime-configs/files/llmisvcconfigs/resources.yaml) ne le fournit pas. Un `baseRef` arbitraire ne remplace pas ce lookup. Pour vérifier le dimensionnement, lire le [constructeur LWS](https://github.com/kserve/kserve/blob/v0.21.0/pkg/controller/v1alpha2/llmisvc/workload_multi_node.go#L167-L192) et [`ParallelismSpec.GetSize()`](https://github.com/kserve/kserve/blob/v0.21.0/pkg/apis/serving/v1alpha2/llm_inference_service_types_func.go#L77-L113). Le tag [`v0.21.0`](https://github.com/kserve/kserve/tree/v0.21.0) pointe sur `d1482554fc4f66dd41aee70e01f5174e24f265bd`.

## 1. Auditer la cible avant tout changement

Demander à l’opérateur : **le modèle exact avec sa révision HF et son format**, le contexte et la concurrence souhaités, le contexte kubeconfig autorisé, le namespace, les trois nœuds GPU attribués, et les politiques réseau/TLS du cluster. Ne pas récupérer de secrets dans ce dépôt. Si l’un des prérequis manque, documenter le blocage plutôt que choisir un autre modèle ou modifier le cluster d’office.

Utiliser `--context` à chaque commande et ne jamais changer le contexte par défaut. Exemples Bash, après avoir exporté `CTX` avec la cible autorisée et `NS` avec le namespace choisi :

```bash
: "${CTX:?exporter le contexte kubeconfig autorisé}"
: "${NS:?exporter le namespace dédié}"
kubectl --context "$CTX" get --raw /version
kubectl --context "$CTX" get crd \
  llminferenceservices.serving.kserve.io \
  llminferenceserviceconfigs.serving.kserve.io \
  leaderworkersets.leaderworkerset.x-k8s.io
kubectl --context "$CTX" get --raw /apis/serving.kserve.io/v1alpha2
kubectl --context "$CTX" get --raw /apis/leaderworkerset.x-k8s.io/v1
kubectl --context "$CTX" get nodes -l kserve-lab.example.com/l40s-worker=true -o json \
  | jq -e '[.items[] | {name: .metadata.name, gpu: .status.allocatable["nvidia.com/gpu"]}] |
           select(length == 3 and all(.[]; .gpu == "2"))'
```

- Faire poser le label d’opt-in `kserve-lab.example.com/l40s-worker=true` **uniquement sur les trois nœuds réservés**, par l’équipe qui administre le cluster ; ou remplacer le sélecteur par un label déjà géré. Vérifier que les GPU sont libres et non virtualisés via time-slicing ou une autre stratégie qui exposerait des ressources logiques. Vérifier les taints, quotas et politiques d’admission. N’ajouter `runtimeClassName`/tolérances que si la plateforme l’exige, dans les deux templates.
- Image candidate épinglée : **vLLM CUDA v0.21.0**, index `sha256:a230095847e93bd4df9888b33dab956fa9504537b828a23657d2b26fed57b5c9`. L’image `linux/amd64` déclarait **CUDA 13.0.2** et le manifest amd64 est `sha256:4ac9b7c6dabc3ec762c0edef4e9245abe98373844da91cc53ee42e5c58280c5b`. Contrôler pilote, Container Toolkit, device plugin et compatibilité de l’image dans un pod de test sans toucher aux pilotes existants. Vérifier que **deux NVIDIA L40S** apparaissent dans le conteneur, pas uniquement sur l’hôte. Épingler aussi les versions de ces composants si l’installation est approuvée.
- Valider DNS LWS, accès Hugging Face depuis les init containers, trafic TCP bidirectionnel entre les pods du groupe (port de rendez-vous **29500**, mais aussi ports dynamiques utilisés par le moteur et NCCL). Vérifier l’interface et le transport NCCL sur le réseau réel ; ne pas supposer RDMA, NVLink ou le nom `eth0`. Des groupes Gloo de contrôle peuvent coexister avec NCCL. Avant le modèle, tester un collectif GPU avec les droits et le réseau prévus si la plateforme le permet.
- Le preset proposé cible **HTTP interne**. Ne pas publier le Service non authentifié. Si la politique exige TLS côté workload KServe, adapter le preset avant de continuer : montage du Secret de certificat généré par KServe, flags `--ssl-certfile` / `--ssl-keyfile` côté leader, probes HTTPS et CA de confiance côté client. Le preset actuel **refuse** de démarrer quand le contrôleur annonce TLS. Ne pas désactiver une politique TLS existante.

**Si les composants sont déjà présents :** vérifier leurs affectations, versions, disponibilité, certificats et comportement avant de modifier quoi que ce soit. Rendre un diff Helm s’il faut un changement. Ne pas réinstaller les CRD, ne pas exécuter un installateur généraliste et ne pas modifier la configuration partagée juste pour ce modèle.

**Installation dédiée seulement, si approuvée et manquante :** le labo a utilisé les charts publiés **`kserve-llmisvc-crd-minimal`** et **`kserve-llmisvc-resources`** au tag exact **v0.21.0**, **LWS v0.10.0** et **cert-manager v1.22.0** pour les certificats des webhooks du chart KServe. Installer les dépendances avant le contrôleur, vérifier les CRD `Established`, la CA des webhooks, le certificat `Ready` et les rollouts. Les deux archives KServe publiées ont respectivement pour SHA-256 `626fb90875f123de8bd78347ffa8a4c93a3248ea1080a059624d860b8d14f10d` et `2ae1edda48da4907d5d333972e60178cc8847a2db56f676d3adb6507777dd361` ([release officielle](https://github.com/kserve/kserve/releases/tag/v0.21.0)). Les valeurs de référence désactivent la création de Gateway, des CRD GIE et de Modelcar ; le chart `kserve-runtime-configs` était installé au labo mais n’est pas requis pour **ce preset autonome sans routeur**. Ne pas installer KServe classique, une Gateway, Ray, EPP ou du stockage pour ce chemin. Vérifier la compatibilité des versions avec le Kubernetes de la cible : la CI KServe LLMISVC du tag est en v1.34.4, le labo en v1.36.4 ; aucun des deux ne certifie la cible GPU.

## 2. Adapter les deux manifests

1. Dans `gpu-llminferenceservice.yaml`, remplacer **`replace-me-model`** par un nom DNS court, `spec.model.name` par l’identifiant d’API voulu et `spec.model.uri` par le snapshot HF épinglé à un **SHA de commit**, pas à `main`. Mettre le namespace approuvé dans les **deux fichiers**, garder la paire TP=2 / PP=3 et un seul réplica.
2. Vérifier dans le code de **la version exacte de vLLM retenue** que l’architecture du checkpoint prend en charge PP, et que ses têtes d’attention/KV et son format de quantification sont compatibles avec TP=2. Vérifier dtype, support CUDA, format des poids, template de chat et taille du contexte. Ne pas activer automatiquement `trust_remote_code`, un parseur d’outils ou un scheduler. Pour un modèle de base sans rendu chat, commencer par `/v1/completions` ; pour un instruct avec un template natif, utiliser `/v1/chat/completions`.
3. Ajuster le preset ou les overrides `spec.template` et `spec.worker` du service. Harmoniser les paramètres moteur sur les deux rôles : `KSERVE_MODEL_DTYPE`, `KSERVE_MAX_MODEL_LEN`, `KSERVE_MAX_NUM_SEQS`, `KSERVE_GPU_MEMORY_UTILIZATION`. Les valeurs proposées (`auto`, `4096`, `2`, `0.85`, mode eager) sont **des valeurs de démarrage, pas un dimensionnement**. Justifier les budgets VRAM, RAM, CPU, `/dev/shm` et stockage local. Les limites de stockage/RAM du YAML et la taille de `emptyDir` ne doivent pas être reprises aveuglément. Vérifier aussi les limites de l’init container KServe, les délais de pull/chargement et le temps de sonde de démarrage. Dimensionner ensuite sur mesures, pas sur les performances du labo CPU.
4. Pour un repo HF privé ou gated, faire injecter le secret par le circuit approuvé. Si une surcharge par modèle est nécessaire, utiliser un `env.valueFrom.secretKeyRef` sur **l’init container nommé `storage-initializer`** dans les deux templates. Le contrôleur conserve ses propres arguments (`URI`, `/mnt/models`) et fusionne cet override ; voir [le code exact](https://github.com/kserve/kserve/blob/v0.21.0/pkg/controller/v1alpha2/llmisvc/workload_storage.go#L397-L450). Ne pas monter la clé dans le conteneur vLLM ni committer un manifeste de Secret. N’exclure des fichiers du snapshot qu’après validation de ce que requièrent le tokenizer et le loader.
5. Garder la première passe simple : pod non-root, pas de privilège, token ServiceAccount désactivé pour ce cas. Vérifier l’accès aux devices et aux caches dans le runtime cible. Préférer un correctif ciblé à `privileged`, au réseau hôte ou au partage d’IPC hôte. Ne pas reprendre les réglages CPU/Gloo du labo.

## 3. Valider à blanc, puis déployer après feu vert

Dans un namespace **dédié et déjà approuvé** : pas de `kubectl apply -f .`. Appliquer le preset avant le service, ce qui évite `ConfigNotFound`. Les exemples suivants supposent que les fichiers ont été adaptés et revus :

```bash
if grep -nE 'replace-me|REPLACE_ME' gpu-llminferenceservice.yaml; then
  echo 'Modèle/commit/nom à renseigner' >&2; exit 1
fi
kubectl --context "$CTX" -n "$NS" apply --dry-run=server -f gpu-pp-preset.yaml
kubectl --context "$CTX" -n "$NS" apply --dry-run=server -f gpu-llminferenceservice.yaml
# Après vérification du diff et accord explicite :
kubectl --context "$CTX" -n "$NS" apply -f gpu-pp-preset.yaml
kubectl --context "$CTX" -n "$NS" apply -f gpu-llminferenceservice.yaml
kubectl --context "$CTX" -n "$NS" get llminferenceservice,leaderworkerset,pods,svc -o wide
```

Le dry-run ne crée aucun groupe LWS et n’exerce ni le placement, ni le téléchargement, ni le moteur. Vérifier ensuite `.status.appliedConfigs` du service (doit citer le preset PP du namespace). Inspecter les **objets générés** plutôt que de présumer que le contrôleur a appliqué tous les champs.

## 4. Critères d’acceptation GPU

1. `LLMInferenceService` `Ready=True`, LWS `Available=True`, `spec.replicas=1`, `leaderWorkerTemplate.size=3`. Trois pods répartis sur trois nœuds physiques, deux L40S visibles chacun. Les trois storage initializers terminent à zéro, la révision téléchargée est correcte, `/mnt/models` provient d’un `emptyDir` et aucun PVC n’est créé **par ce modèle**.
2. Les logs des conteneurs `main` confirment **six rangs**, avec `world_size=6`, trois rangs PP (0–2), deux rangs TP (0–1) par stage et le transport NCCL effectif pour les groupes GPU. Un `Gloo` de contrôle ou un probe vert seul ne vaut pas preuve. Relever les erreurs/avertissements réels et arrêter au premier échec non expliqué.
3. Inspecter l’EndpointSlice du Service de travail (normalement `<nom>-kserve-workload-svc` pour un nom court) : **seul le leader** est un endpoint prêt. Tester via un `port-forward` du **Service** lié à `127.0.0.1`, plutôt que via un NodePort ou un Gateway public. Vérifier `/health`, `/v1/models`, faire une requête courte à l’endpoint adapté au modèle et obtenir du texte, `usage.completion_tokens > 0`, et un compteur `/metrics` qui augmente. Utiliser un prompt non sensible et prévoir une échéance explicite ; ne pas simuler de réponse ni substituer un autre modèle.
4. Mesurer aussi la VRAM par GPU, la RAM et l’espace disque local (pic téléchargement + chargement), le temps de démarrage, la latence du premier token, le débit et les erreurs sous charge représentative. Vérifier qu’aucun EPP ou autre workload n’a été créé pour ce modèle. En préproduction seule, avec autorisation, tester la perte d’un worker : KServe configure `RecreateGroupOnPodRestart`, ce qui recrée le groupe et ses volumes temporaires. Avec un seul réplica, prévoir une indisponibilité pendant la reprise.

**Retour arrière :** pour retirer seulement ce déploiement, supprimer **son** `LLMInferenceService` dans le namespace dédié, attendre la disparition de son groupe LWS et de ses pods, puis réappliquer le manifeste et la révision précédents si disponibles. Retirer le preset seulement après avoir vérifié qu’aucun autre service du namespace ne le référence. Ne pas supprimer de CRD, de contrôleurs partagés ou de namespace de production. Les weights `emptyDir` disparaissent avec les pods ; un rollback les retélécharge.

**Compte rendu attendu de l’agent :** différences apportées aux deux YAML, modèle/commit et versions exactes, inventaire de placement et six rangs, résultat de la requête et métriques, limites mesurées, causes racines des échecs et plan de retour arrière. Indiquer clairement tout ce qui reste non testé.
# kserve
# kserve
# kserve
