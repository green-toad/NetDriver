rm -rf bin/
dotnet restore && dotnet build -c Release
cp bin/Release/net10.0/NetDriver.dll ../nothingProto/lib/NetDriver.dll
