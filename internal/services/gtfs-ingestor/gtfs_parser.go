package gtfs_ingestor

import (
	"encoding/csv"
	"os"
	"path/filepath"
	"strconv"
)

type GTFSParser struct{}

func NewGTFSParser() *GTFSParser {
	return &GTFSParser{}
}

func (p *GTFSParser) ProcessAgencyFile(filePath string) ([]Agency, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) <= 1 {
		return nil, nil
	}

	var agencies []Agency
	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		agency := Agency{
			ID:       record[0],
			Name:     record[1],
			URL:      record[2],
			Timezone: record[3],
		}

		if len(record) > 4 {
			agency.Language = record[4]
		}
		if len(record) > 5 {
			agency.Phone = record[5]
		}
		if len(record) > 6 {
			agency.FareURL = record[6]
		}
		if len(record) > 7 {
			agency.Email = record[7]
		}

		agencies = append(agencies, agency)
	}

	return agencies, nil
}

func (p *GTFSParser) ProcessRoutesFile(filePath string) ([]Route, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) <= 1 {
		return nil, nil
	}

	var routes []Route
	for _, record := range records[1:] {
		if len(record) < 5 {
			continue
		}

		routeType, _ := strconv.Atoi(record[4])
		route := Route{
			ID:        record[0],
			AgencyID:  record[1],
			ShortName: record[2],
			LongName:  record[3],
			Type:      routeType,
		}

		if len(record) > 5 {
			route.Desc = record[5]
		}
		if len(record) > 6 {
			route.Color = record[6]
		}
		if len(record) > 7 {
			route.TextColor = record[7]
		}
		if len(record) > 8 {
			route.URL = record[8]
		}

		routes = append(routes, route)
	}

	return routes, nil
}

func (p *GTFSParser) ProcessStopsFile(filePath string) ([]Stop, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) <= 1 {
		return nil, nil
	}

	var stops []Stop
	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		lat, _ := strconv.ParseFloat(record[2], 64)
		lon, _ := strconv.ParseFloat(record[3], 64)
		stop := Stop{
			ID:   record[0],
			Name: record[1],
			Lat:  lat,
			Lon:  lon,
		}

		if len(record) > 4 {
			stop.Code = record[4]
		}
		if len(record) > 5 {
			stop.Desc = record[5]
		}
		if len(record) > 6 {
			stop.ZoneID = record[6]
		}
		if len(record) > 7 {
			stop.URL = record[7]
		}
		if len(record) > 8 {
			locationType, _ := strconv.Atoi(record[8])
			stop.LocationType = locationType
		}
		if len(record) > 9 {
			stop.ParentStation = record[9]
		}
		if len(record) > 10 {
			stop.Timezone = record[10]
		}
		if len(record) > 11 {
			wheelchair, _ := strconv.Atoi(record[11])
			stop.Wheelchair = wheelchair
		}

		stops = append(stops, stop)
	}

	return stops, nil
}

func (p *GTFSParser) CreateMockGTFSFiles(dir string) error {
	// Create mock agency.txt
	agencyFile, err := os.Create(filepath.Join(dir, "agency.txt"))
	if err != nil {
		return err
	}
	defer agencyFile.Close()

	agencyWriter := csv.NewWriter(agencyFile)
	agencyWriter.Write([]string{"agency_id", "agency_name", "agency_url", "agency_timezone"})
	agencyWriter.Write([]string{"mumbai_metro", "Mumbai Metro", "https://mumaimmetro.org", "Asia/Kolkata"})
	agencyWriter.Flush()

	// Create mock routes.txt
	routesFile, err := os.Create(filepath.Join(dir, "routes.txt"))
	if err != nil {
		return err
	}
	defer routesFile.Close()

	routesWriter := csv.NewWriter(routesFile)
	routesWriter.Write([]string{"route_id", "agency_id", "route_short_name", "route_long_name", "route_type"})
	routesWriter.Write([]string{"line_1", "mumbai_metro", "Line 1", "Versova-Andheri-Ghatkopar", "1"})
	routesWriter.Write([]string{"line_2", "mumbai_metro", "Line 2", "Dahisar-Charkop-Bandra-Mankhurd", "1"})
	routesWriter.Flush()

	// Create mock stops.txt
	stopsFile, err := os.Create(filepath.Join(dir, "stops.txt"))
	if err != nil {
		return err
	}
	defer stopsFile.Close()

	stopsWriter := csv.NewWriter(stopsFile)
	stopsWriter.Write([]string{"stop_id", "stop_name", "stop_lat", "stop_lon"})
	stopsWriter.Write([]string{"versova", "Versova", "19.1244", "72.8460"})
	stopsWriter.Write([]string{"andheri", "Andheri", "19.1197", "72.8465"})
	stopsWriter.Write([]string{"ghatkopar", "Ghatkopar", "19.0886", "72.9081"})
	stopsWriter.Flush()

	return nil
}

func (p *GTFSParser) ProcessTripsFile(filePath string) ([]Trip, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) <= 1 {
		return nil, nil
	}

	var trips []Trip
	for _, record := range records[1:] {
		if len(record) < 4 {
			continue
		}

		trip := Trip{
			ID:        record[0],
			RouteID:   record[1],
			ServiceID: record[2],
			Headsign:  record[3],
		}

		if len(record) > 4 {
			trip.ShortName = record[4]
		}
		if len(record) > 5 {
			directionID, _ := strconv.Atoi(record[5])
			trip.DirectionID = directionID
		}
		if len(record) > 6 {
			trip.BlockID = record[6]
		}
		if len(record) > 7 {
			trip.ShapeID = record[7]
		}
		if len(record) > 8 {
			wheelchair, _ := strconv.Atoi(record[8])
			trip.Wheelchair = wheelchair
		}
		if len(record) > 9 {
			bikes, _ := strconv.Atoi(record[9])
			trip.Bikes = bikes
		}

		trips = append(trips, trip)
	}

	return trips, nil
}

func (p *GTFSParser) ProcessStopTimesFile(filePath string) ([]StopTime, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	if len(records) <= 1 {
		return nil, nil
	}

	var stopTimes []StopTime
	for _, record := range records[1:] {
		if len(record) < 5 {
			continue
		}

		stopSequence, _ := strconv.Atoi(record[4])
		stopTime := StopTime{
			TripID:        record[0],
			ArrivalTime:   record[1],
			DepartureTime: record[2],
			StopID:        record[3],
			StopSequence:  stopSequence,
		}

		if len(record) > 5 {
			stopTime.StopHeadsign = record[5]
		}
		if len(record) > 6 {
			pickupType, _ := strconv.Atoi(record[6])
			stopTime.PickupType = pickupType
		}
		if len(record) > 7 {
			dropOffType, _ := strconv.Atoi(record[7])
			stopTime.DropOffType = dropOffType
		}
		if len(record) > 8 {
			shapeDist, _ := strconv.ParseFloat(record[8], 64)
			stopTime.ShapeDistTraveled = shapeDist
		}

		stopTimes = append(stopTimes, stopTime)
	}

	return stopTimes, nil
}
