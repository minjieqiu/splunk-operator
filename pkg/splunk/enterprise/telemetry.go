package enterprise

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	enterpriseApiV3 "github.com/splunk/splunk-operator/api/v3"
	enterpriseApi "github.com/splunk/splunk-operator/api/v4"
	splclient "github.com/splunk/splunk-operator/pkg/splunk/client"
	splcommon "github.com/splunk/splunk-operator/pkg/splunk/common"
	splutil "github.com/splunk/splunk-operator/pkg/splunk/util"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	requeAfterInSeconds = 30
)

//+kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch

type Telemetry struct {
	Type          string                 `json:"type"`
	Component     string                 `json:"component"`
	OptInRequired int                    `json:"optInRequired"`
	Data          map[string]interface{} `json:"data"`
	Test          bool                   `json:"test"`
}

func ApplyTelemetry(ctx context.Context, client splcommon.ControllerClient, cm *corev1.ConfigMap) (reconcile.Result, error) {

	// unless modified, reconcile for this object will be requeued after 10 seconds
	result := reconcile.Result{
		Requeue:      true,
		RequeueAfter: time.Second * requeAfterInSeconds,
	}

	reqLogger := log.FromContext(ctx)
	scopedLog := reqLogger.WithName("ApplyTelemetry")

	for k, v := range cm.Data {
		scopedLog.Info("Retrieved telemetry keys", "key", k, "value", v)
	}

	var data map[string]interface{}
	data = make(map[string]interface{})

	// Add SOK version
	data[telSOKVersionKey] = "3.0.0"
	// Add per CR telemetry
	crList := collectCRTelData(ctx, client, data)
	// Add telemetry set in this configmap, i.e splunk POD's telemetry
	collectCMTelData(ctx, cm, data)

	// Now send the telemetry
	for _, cr := range crList {
		success := sendTelemetry(ctx, client, cr, data)
		if success {
			return result, nil
		}
	}

	return result, errors.New("Failed to send telemetry data")
}

func collectCRTelData(ctx context.Context, client splcommon.ControllerClient, crTelData map[string]interface{}) []splcommon.MetaObject {
	reqLogger := log.FromContext(ctx)
	scopedLog := reqLogger.WithName("collectCRTelData")

	var crList []splcommon.MetaObject
	crList = make([]splcommon.MetaObject, 0)

	//var instanceID InstanceType
	//var telAppName string

	var err error
	var standaloneList enterpriseApi.StandaloneList
	//instanceID = SplunkStandalone
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "stdaln")
	err = client.List(ctx, &standaloneList)
	if err != nil {
		scopedLog.Error(err, "Failed to list standalone objects")
	} else if len(standaloneList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range standaloneList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"replicas":             fmt.Sprintf("%d", cr.Status.Replicas),
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[standaloneList.Items[0].Kind] = telDataList
	}

	var lmanagerList enterpriseApi.LicenseManagerList
	//instanceID = SplunkLicenseManager
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "lmanager")
	err = client.List(ctx, &lmanagerList)
	if err != nil {
		scopedLog.Error(err, "Failed to list LicenseManager objects")
	} else if len(lmanagerList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range lmanagerList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"name":                 cr.GetName(),
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[lmanagerList.Items[0].Kind] = telDataList
	}

	var lmasterList enterpriseApiV3.LicenseMasterList
	//instanceID = SplunkLicenseMaster
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "lmaster")
	err = client.List(ctx, &lmasterList)
	if err != nil {
		scopedLog.Error(err, "Failed to list LicenseMaster objects")
	} else if len(lmasterList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range lmasterList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"name":                 cr.GetName(),
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
			crTelData[lmasterList.Items[0].Kind] = telDataList
		}
		crTelData[lmasterList.Items[0].Kind] = telDataList
	}

	var shcList enterpriseApi.SearchHeadClusterList
	//instanceID = SplunkSearchHead
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "shc")
	err = client.List(ctx, &shcList)
	if err != nil {
		scopedLog.Error(err, "Failed to list SearchHeadCluster objects")
	} else if len(shcList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range shcList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"name":                 cr.GetName(),
				"replicas":             fmt.Sprintf("%d", cr.Status.Replicas),
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[shcList.Items[0].Kind] = telDataList
	}

	var idxList enterpriseApi.IndexerClusterList
	//instanceID = SplunkSearchHead
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "shc")
	err = client.List(ctx, &idxList)
	if err != nil {
		scopedLog.Error(err, "Failed to list SearchHeadCluster objects")
	} else if len(idxList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range idxList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"name":                 cr.GetName(),
				"replicas":             fmt.Sprintf("%d", cr.Status.Replicas),
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[idxList.Items[0].Kind] = telDataList
	}

	var cmanagerList enterpriseApi.ClusterManagerList
	//instanceID = SplunkClusterManager
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "cmanager")
	err = client.List(ctx, &cmanagerList)
	if err != nil {
		scopedLog.Error(err, "Failed to list ClusterManager objects")
	} else if len(cmanagerList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range cmanagerList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[cmanagerList.Items[0].Kind] = telDataList
	}

	var cmasterList enterpriseApiV3.ClusterMasterList
	//instanceID = SplunkClusterMaster
	//telAppName = fmt.Sprintf(telAppNameTemplateStr, "cmaster")
	err = client.List(ctx, &cmasterList)
	if err != nil {
		scopedLog.Error(err, "Failed to list ClusterMaster objects")
	} else if len(cmasterList.Items) > 0 {
		var telDataList []map[string]string
		telDataList = make([]map[string]string, 0)
		for _, cr := range cmasterList.Items {
			crList = append(crList, &cr)

			telDataList = append(telDataList, map[string]string{
				"etc_storage_class":    cr.Spec.EtcVolumeStorageConfig.StorageClassName,
				"etc_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
				"var_storage_class":    cr.Spec.VarVolumeStorageConfig.StorageClassName,
				"var_storage_capacity": cr.Spec.EtcVolumeStorageConfig.StorageCapacity,
			})
		}
		crTelData[cmasterList.Items[0].Kind] = telDataList
	}

	return crList
}

func collectCMTelData(ctx context.Context, cm *corev1.ConfigMap, data map[string]interface{}) {
	reqLogger := log.FromContext(ctx)
	scopedLog := reqLogger.WithName("collectCMTelData")
	scopedLog.Info("Start")

	for key, val := range cm.Data {
		var compData interface{}
		scopedLog.Info("mqiu: Processing telemetry input from other components", "key", key, "value", val)
		err := json.Unmarshal([]byte(val), &compData)
		if err != nil {
			scopedLog.Info("Not able to unmarshal. Will include the input as string", "key", key, "value", val)
			data[key] = val
		} else {
			data[key] = compData
		}
	}
}

// Send telemetry
func sendTelemetry(ctx context.Context, client splcommon.ControllerClient, cr splcommon.MetaObject, data map[string]interface{}) bool {
	reqLogger := log.FromContext(ctx)
	scopedLog := reqLogger.WithName("sendTelemetry").WithValues(
		"name", cr.GetObjectMeta().GetName(),
		"namespace", cr.GetObjectMeta().GetNamespace(),
		"kind", cr.GetObjectKind().GroupVersionKind().Kind)
	scopedLog.Info("Start")

	var instanceID InstanceType
	switch cr.GetObjectKind().GroupVersionKind().Kind {
	case "Standalone":

		instanceID = SplunkStandalone
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "stdaln")
	case "LicenseManager":
		instanceID = SplunkLicenseManager
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "lmanager")
	case "LicenseMaster":
		instanceID = SplunkLicenseMaster
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "lmaster")
	case "SearchHeadCluster":
		instanceID = SplunkSearchHead
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "shc")
	case "ClusterMaster":
		instanceID = SplunkClusterMaster
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "cmaster")
	case "ClusterManager":
		instanceID = SplunkClusterManager
		//telAppName = fmt.Sprintf(telAppNameTemplateStr, "cmanager")
	default:
		return false
	}

	serviceName := GetSplunkServiceName(instanceID, cr.GetName(), false)
	scopedLog.Info("mqiu: got service name", "serviceName", serviceName)

	splunkReadableData, err := splutil.GetSplunkReadableNamespaceScopedSecretData(ctx, client, cr.GetNamespace())
	if err != nil {
		scopedLog.Error(err, "Failed to retrieve secrets")
		return false
	}
	adminPwd, foundSecret := splunkReadableData["password"]
	if !foundSecret {
		scopedLog.Info("Failed to find admin password")
		return false
	}
	splunkClient := splclient.NewSplunkClient(fmt.Sprintf("https://%s:8089", serviceName), "admin", string(adminPwd))

	var licenseInfo *splclient.LicenseInfo
	licenseInfo, err = splunkClient.GetLicenseInfo()
	if err != nil {
		scopedLog.Error(err, "Failed to retrieve the license info")
		return false
	} else {
		data[telLicenseInfoKey] = *licenseInfo
	}
	telemetry := Telemetry{
		Type:          "event",
		Component:     "sok",
		OptInRequired: 2,
		Data:          data,
		Test:          true,
	}

	path := fmt.Sprintf("/servicesNS/nobody/%s/telemetry-metric", telAppNameStr)
	bodyBytes, err := json.Marshal(telemetry)
	if err != nil {
		scopedLog.Error(err, "Failed to marshal to bytes")
		return false
	}
	scopedLog.Info("Sending request", "path", path, "body", string(bodyBytes))

	response, err := splunkClient.SendTelemetry(path, bodyBytes)
	if err != nil {
		scopedLog.Error(err, "Failed")
		return false
	} else {
		scopedLog.Info("Done", "message", response.Message, "metricValueId", response.MetricValueID)
		return true
	}
}
