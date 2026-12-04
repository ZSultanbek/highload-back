KUBE_CONTEXT ?= sis4
NAMESPACE    ?= sis4
IMAGE        ?= sis4-image-service:latest

.PHONY: test build k8s-up image deploy seed status hpa-watch loadtest k8s-down

test:
	go test -race -v ./...

build:
	go build ./...

k8s-up:
	minikube start -p $(KUBE_CONTEXT) --driver=docker --cpus=4 --memory=4608
	minikube -p $(KUBE_CONTEXT) addons enable metrics-server

image:
	docker build -t $(IMAGE) .
	minikube -p $(KUBE_CONTEXT) image load $(IMAGE)

deploy:
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/namespace.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/configmap.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/postgres.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/redis.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/kafka.yaml
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) rollout status deploy/postgres --timeout=120s
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) rollout status deploy/redis --timeout=120s
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) rollout status deploy/kafka --timeout=180s
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) wait --for=condition=complete job/kafka-init-topics --timeout=120s
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/api.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/worker.yaml
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/hpa.yaml
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) rollout status deploy/image-api --timeout=120s
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) rollout status deploy/image-worker --timeout=120s

seed:
	KUBE_CONTEXT=$(KUBE_CONTEXT) KUBE_NAMESPACE=$(NAMESPACE) ./scripts/seed.sh

status:
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) get pods,svc,hpa

loadtest:
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) delete job image-loadtest --ignore-not-found
	kubectl --context=$(KUBE_CONTEXT) apply -f k8s/loadtest-job.yaml
	kubectl --context=$(KUBE_CONTEXT) -n $(NAMESPACE) logs -f job/image-loadtest

k8s-down:
	minikube delete -p $(KUBE_CONTEXT)
