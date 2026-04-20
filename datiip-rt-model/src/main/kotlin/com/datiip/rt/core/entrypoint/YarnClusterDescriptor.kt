package com.datiip.rt.core.entrypoint

import org.apache.flink.client.deployment.ClusterDeploymentException
import org.apache.flink.client.deployment.ClusterSpecification
import org.apache.flink.client.program.ClusterClient
import org.apache.flink.client.program.rest.RestClusterClient
import org.apache.flink.configuration.Configuration
import org.apache.flink.runtime.jobgraph.JobGraph
import org.apache.flink.yarn.entrypoint.YarnJobClusterEntrypoint
import org.apache.flink.yarn.entrypoint.YarnSessionClusterEntrypoint
import org.apache.hadoop.yarn.api.records.ApplicationId
import org.apache.hadoop.yarn.api.records.ApplicationReport
import org.apache.hadoop.yarn.client.api.YarnClient
import org.apache.hadoop.yarn.conf.YarnConfiguration

/**
 * @ClassName YarnClusterDescriptor
 * @Description
 * @Author huyukang
 * @Date 2021/6/16  9:52
 **/


class YarnClusterDescriptor(flinkConfiguration: Configuration, yarnConfiguration: YarnConfiguration, configurationDirectory: String, yarnClient: YarnClient, sharedYarnClient: Boolean) : AbstractYarnClusterDescriptor(flinkConfiguration, yarnConfiguration, configurationDirectory, yarnClient, sharedYarnClient) {


    override val yarnSessionClusterEntrypoint: String = YarnSessionClusterEntrypoint::class.java.name
    override val yarnJobClusterEntrypoint: String = YarnJobClusterEntrypoint::class.java.name

    override fun createYarnClusterClient(descriptor: AbstractYarnClusterDescriptor, numberTaskManagers: Int, slotsPerTaskManager: Int, report: ApplicationReport, flinkConfiguration: Configuration, perJobCluster: Boolean): ClusterClient<ApplicationId> {

        return RestClusterClient(flinkConfiguration, report.applicationId)
    }



    @Throws(ClusterDeploymentException::class)
    override fun deployJobCluster(clusterSpecification: ClusterSpecification, jobGraph: JobGraph, detached: Boolean): ClusterClient<ApplicationId> {
        jobGraph.allowQueuedScheduling = true
        return try {
            deployInternal(clusterSpecification, "Flink per-job cluster", this.yarnJobClusterEntrypoint, jobGraph, detached)
        } catch (var5: Exception) {
            throw ClusterDeploymentException("Could not deploy Yarn job cluster.", var5)
        }
    }


}
