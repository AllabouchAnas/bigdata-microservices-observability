$Base = "https://repo.maven.apache.org/maven2"
$Dir = ".\storage\spark\jars"

$Files = @(
    @{
        Name = "spark-sql-kafka-0-10_2.12-3.5.1.jar"
        Url = "$Base/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar"
    },
    @{
        Name = "spark-token-provider-kafka-0-10_2.12-3.5.1.jar"
        Url = "$Base/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar"
    },
    @{
        Name = "kafka-clients-3.4.1.jar"
        Url = "$Base/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"
    },
    @{
        Name = "commons-pool2-2.11.1.jar"
        Url = "$Base/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
    }
)

foreach ($File in $Files) {
    Write-Host "Downloading $($File.Name)..."
    Invoke-WebRequest -Uri $File.Url -OutFile (Join-Path $Dir $File.Name)
}